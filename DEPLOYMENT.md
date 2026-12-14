# Deploying Evento live

**Evento — Directly connected to events**

Evento is not a single web service. A real live deployment needs all of:

| Part | Role |
|---|---|
| React frontend | Dashboard |
| FastAPI API | Accepts events, writes event + outbox |
| Worker | Outbox relay + Kafka consumer (must run continuously) |
| Kafka | Event delivery (at-least-once) |
| PostgreSQL | Source of truth for idempotency |
| Redis | Rate limiting only |

If the worker or Kafka is missing, submitted events stay `PENDING` forever.
That is not a live Evento, so this guide does not pretend otherwise.

---

## Option A — One VPS with Docker Compose (recommended)

Everything runs on one small server (2–4 GB RAM). This is the simplest
true deployment and usually the cheapest always-on option.

1. Point a domain/subdomain (e.g. `evento.example.com`) at the VPS with a
   DNS `A` record.
2. Install Docker + Docker Compose on the VPS.
3. Clone the repo and create the production env file:

   ```bash
   git clone https://github.com/saicharan-cmd/evento.git
   cd evento
   cp .env.production.example .env.production
   # Edit .env.production: real domain + strong random passwords
   # (openssl rand -hex 32). Never commit this file.
   ```

4. Start the production stack:

   ```bash
   docker compose --env-file .env.production -f docker-compose.prod.yml up -d --build
   ```

5. Open `https://<your-domain>`. Caddy issues HTTPS automatically and is
   the only service publishing ports (80/443). PostgreSQL, Kafka, Redis,
   the API, Prometheus and Grafana stay on the internal Docker network.

Verify end to end:

```bash
curl https://<your-domain>/health
# Submit an event from the dashboard -> 201, status becomes COMPLETED.
# Send duplicate -> 200 duplicate, still exactly one business record.
```

Back up the `postgres-data` volume regularly; it holds the idempotency
records and business effects.

---

## Option B — Render + managed Kafka

`render.yaml` is a ready Blueprint: static frontend, Docker API, Docker
worker, Render Postgres, Render Key Value (Redis), and external managed
Kafka over SASL/TLS.

Read the cost warning at the top of `render.yaml` first:

- **Render background workers have no free plan.** The worker is on the
  paid `starter` plan (about **$7/month**). Without the worker, events
  never complete.
- The free API web service spins down after ~15 minutes idle and takes
  about a minute to wake. Upgrade it to `starter` (~$7/month) for a
  snappy always-on demo.
- Free Render Postgres **expires after 30 days** (1 GB cap). Upgrade or
  move to Neon before then.
- Kafka is external: create a managed cluster (for example Aiven's free
  Kafka tier, or Confluent Cloud Basic), create the `events` topic, and
  enter its bootstrap server + SASL credentials when Render prompts for
  the `sync: false` env vars. Credentials are never stored in git.
  - Aiven/Redpanda: `KAFKA_SASL_MECHANISM=SCRAM-SHA-256`
  - Confluent Cloud: `KAFKA_SASL_MECHANISM=PLAIN`
- Set `VITE_API_BASE_URL` on the static site to the API URL and
  `CORS_ORIGINS` on the API to the frontend URL. Redeploy the static
  site after changing `VITE_API_BASE_URL` (it is baked in at build time).

Steps: push this repo to GitHub, then in Render choose
**New → Blueprint**, select the repo, review the plan/cost summary,
fill in the prompted env vars, and apply. Verify with the same
submit → duplicate → `COMPLETED` checks as above.

---

## Option C — No-card free deployment (Render + Aiven + Neon + Upstash)

For when a VPS/Oracle account is not possible (Oracle signup asks for a
card). Everything below is free and needs **no credit card**. The trick:
Render background workers have no free plan, so the API process also runs
the worker with `EMBED_WORKER=true` (outbox relay + Kafka consumer +
stale-processing recovery as supervised background tasks). One free Render
web service does both jobs. `render-free.yaml` is the ready Blueprint;
`render.yaml` (Option B, paid worker) is unchanged.

| Part | Free service | Notes |
|---|---|---|
| Frontend | Render static site | `evento` |
| API + worker | Render free web service | `evento-api`, `EMBED_WORKER=true` |
| Kafka | Aiven free tier | SASL_SSL, SCRAM-SHA-256 |
| PostgreSQL | Neon free | No 30-day expiry (unlike Render free Postgres) |
| Redis | Upstash free | Rate limiting only |

### Honest tradeoffs

- The free Render web service **spins down after ~15 minutes idle** and
  takes about a minute to wake on the next request. While asleep, nothing
  processes — but accepted events wait safely in Postgres/the outbox and
  complete after wake-up. First dashboard load after idle is slow.
- Aiven free Kafka **powers off after ~24 hours with no produce/consume**
  (topic data can be lost on shutdown; config is kept). Wake it with one
  click in the Aiven Console (Power on). While Kafka is down the API keeps
  serving, events stay `PENDING`, and `/ready` reports `503 degraded` with
  worker status instead of pretending everything is fine. The embedded
  worker retries with backoff and recovers by itself once Kafka is back.
- Aiven free limits: ~250 KiB/s throughput, up to 5 topics x 2 partitions,
  ~3-day retention, one free Kafka per organization. Plenty for a demo.
- Neon free Postgres scales to zero when idle; first query after idle is
  slower. Use the **direct (non-pooled)** connection string — the pooled
  PgBouncer endpoint can break asyncpg prepared statements.
- If Redis/Upstash is unreachable, rate limiting falls back to in-memory;
  idempotency never depends on Redis.
- Do not run a separate worker while `EMBED_WORKER=true`.

### Steps

1. **Aiven free Kafka** (aiven.io, no card): create account -> create
   service -> Apache Kafka -> **Free** plan. When it is running:
   - Topics -> create topic **`events`** (2 partitions is fine).
   - Overview/Connection information: note the **Service URI** host:port
     (bootstrap server), username (usually `avnadmin`), and password.
2. **Neon free Postgres** (neon.tech, no card): create account -> new
   project `evento` -> copy the connection string. Use the direct host
   (the one **without** `-pooler`). `postgres://...?sslmode=require` is
   normalized automatically by the app.
3. **Upstash free Redis** (upstash.com, no card): create account -> Redis
   -> create database `evento` -> copy the `rediss://...` URL.
4. **Render Blueprint**: dashboard -> **New -> Blueprint** -> connect
   `saicharan-cmd/evento` -> set **Blueprint Path** to `render-free.yaml`
   -> review (both services must show **Free**) -> apply. Render prompts
   for the `sync: false` env vars; enter secrets **only in the Render
   dashboard, never in chat or git**:
   - `DATABASE_URL` = Neon connection string
   - `REDIS_URL` = Upstash `rediss://...` URL
   - `KAFKA_BOOTSTRAP_SERVERS` = Aiven host:port
   - `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` = Aiven credentials
   - `CORS_ORIGINS` = frontend URL, e.g. `https://evento.onrender.com`
   - `VITE_API_BASE_URL` = API URL, e.g. `https://evento-api.onrender.com`
     (if Render added a suffix to either service name, use the actual
     URLs from the dashboard; then redeploy the static site, because
     `VITE_API_BASE_URL` is baked in at build time, and update
     `CORS_ORIGINS` on the API to match the real frontend origin).
5. **Verify**: open the frontend URL (allow ~1 minute for first wake),
   submit an event -> `201`, status becomes `COMPLETED`; send duplicate ->
   `200 duplicate`, still one business record. Check
   `https://<api-url>/ready` -> `ready`, `kafka: connected`.

### Wake-up routine (after idle days)

1. Aiven Console -> Kafka service -> **Power on** if powered off.
2. Open the frontend URL and wait for the free web service to wake.
3. `/ready` should go from `degraded` to `ready` within a minute or two;
   queued `PENDING` events then complete on their own.


---

## Environment variables

| Variable | Used by | Notes |
|---|---|---|
| `DATABASE_URL` | API, worker | `postgres://…` URLs from Render/Neon are normalized automatically |
| `KAFKA_BOOTSTRAP_SERVERS` | worker | `kafka:9092` locally, managed host in production |
| `KAFKA_SECURITY_PROTOCOL` | worker | `PLAINTEXT` local, `SASL_SSL` managed |
| `KAFKA_SASL_MECHANISM` | worker | `PLAIN` or `SCRAM-SHA-256`/`512` |
| `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` | worker | Managed Kafka credentials; secrets, never commit |
| `KAFKA_SSL_CAFILE` / `KAFKA_SSL_CA_PEM` | worker | Optional CA bundle path, or PEM text (Aiven project CA) |
| `REDIS_URL` | API | Rate limiting only |
| `CORS_ORIGINS` | API | Comma-separated frontend origins |
| `VITE_API_BASE_URL` | frontend build | Only for split frontend/API hosting |
| `RATE_LIMIT_PER_MINUTE` | API | Lower it for a public demo (e.g. 120) |
| `EMBED_WORKER` | API | `true` runs relay+consumer inside the API process (Option C); default off |
| `PORT` | API | Set by Render; defaults to 8000 |

## Public-demo safety checklist

- No login is needed for the portfolio demo, but keep rate limiting on.
- Never publish PostgreSQL, Kafka, Redis, Prometheus or Grafana ports.
- Use strong random passwords everywhere; rotate anything ever shared.
- Keep the worker and Kafka running, or events will pile up as `PENDING`.
- Watch the free Postgres expiry date if you use Render's free database.
