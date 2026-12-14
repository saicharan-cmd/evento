# Evento

**Directly connected to events.**

Evento is an idempotent event processing engine — a reliable event-processing service built with **React, FastAPI, PostgreSQL, Kafka, and Redis**.

It prevents duplicate business operations when the same event is delivered more than once, a consumer crashes, or a network failure occurs.

## Contents

- [What it does](#what-it-does)
- [Core guarantee](#core-guarantee)
- [Architecture](#architecture)
- [How an event flows](#how-an-event-flows)
- [Tech stack](#tech-stack)
- [Quick start](#quick-start)
- [Try an event](#try-an-event)
- [API endpoints](#api-endpoints)
- [Event lifecycle](#event-lifecycle)
- [Failure handling](#failure-handling)
- [Database tables](#database-tables)
- [Tests](#tests)
- [Project structure](#project-structure)
- [Security](#security)
- [Limitations](#limitations)
- [Deployment](#deployment)

---

## What it does

- Accepts events through a REST API.
- Stores accepted events safely in PostgreSQL.
- Publishes events to Kafka using the transactional outbox pattern.
- Processes events asynchronously with independent handlers.
- Detects duplicate events using `event_id`.
- Retries temporary failures with exponential backoff.
- Moves permanently failed events to a dead-letter queue.
- Supports manual retry and event replay.
- Exposes health checks, metrics, Prometheus, and Grafana.
- Includes a React dashboard to submit events, test duplicates, retry failures, replay events, and watch metrics live.

---

## Core guarantee

> Kafka delivery is **at-least-once**, so an event may be delivered more than once.

> The business effect is **effectively-once** inside PostgreSQL.

For example, if `PAYMENT_COMPLETED` is delivered 100 times, only one payment record is created.

This works because the following are saved in **one database transaction**:

1. The business record, such as a payment ledger entry.
2. The processed-event record.
3. The event status as `COMPLETED`.

Unique database constraints ensure that only one concurrent delivery can commit successfully. Other deliveries return the stored result.

Redis is used only for rate limiting. PostgreSQL is the source of truth for idempotency.

---

## Architecture

```mermaid
flowchart LR
    Client[React Dashboard] -->|POST event| API[FastAPI API]
    API -->|Save event + outbox| DB[(PostgreSQL)]
    Relay[Outbox Relay] -->|Read unpublished events| DB
    Relay -->|Publish event| Kafka[(Kafka)]
    Kafka --> Worker[Event Worker]
    Worker -->|Save result + business effect| DB
    API -.->|Rate limiting| Redis[(Redis)]
    Prometheus -->|Collect metrics| API
    Grafana --> Prometheus
```

---

## How an event flows

1. A client sends an event to `POST /api/v1/events`.
2. The API validates the event.
3. PostgreSQL stores the event and an outbox record in one transaction.
4. The outbox relay publishes the event to Kafka.
5. The worker consumes the event.
6. The correct handler processes it based on `event_type`.
7. The business effect and processed-event record are committed together.
8. The Kafka offset is committed only after processing succeeds.

If the same event arrives again, the stored result is returned instead of running the business operation again.

---

## Tech stack

| Area | Technology |
|---|---|
| Language | Python 3.12+, TypeScript |
| Frontend | React + Vite |
| API | FastAPI |
| Database | PostgreSQL |
| Message broker | Apache Kafka |
| Cache / rate limiting | Redis |
| ORM | SQLAlchemy |
| Migrations | Alembic |
| Validation | Pydantic |
| Testing | Pytest |
| Containers | Docker and Docker Compose |
| Monitoring | Prometheus and Grafana |
| API docs | Swagger / OpenAPI |

---

## Quick start

### Requirements

- Docker
- Docker Compose

### Run the project

```bash
cp .env.example .env
docker compose up --build
```

### Open the services

| Service | URL |
|---|---|
| **Frontend dashboard** | **http://localhost:5173** |
| API documentation | http://localhost:8000/docs |
| Health check | http://localhost:8000/health |
| Readiness check | http://localhost:8000/ready |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 |

Docker Compose starts:

- React frontend (nginx, proxies `/api` to the API service)
- FastAPI API
- Event worker
- PostgreSQL
- Kafka
- Redis
- Prometheus
- Grafana

> Change the example passwords in `.env` before using this outside local development.

### Frontend development (without Docker for the UI)

Run the backend first (`docker compose up --build`, or the API alone on port 8000), then:

```bash
cd frontend
npm install
npm run dev        # http://localhost:5173, proxies /api to localhost:8000
```

Other commands: `npm run build` (type-check + production build) and `npm run preview`.
To point the UI at a backend on another origin, set `VITE_API_BASE_URL` (for example
`VITE_API_BASE_URL=http://localhost:8000 npm run dev`) and make sure that origin is listed
in the backend's `CORS_ORIGINS`.

---

## Try an event

```bash
curl -X POST http://localhost:8000/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "evt_10001",
    "event_type": "PAYMENT_COMPLETED",
    "aggregate_id": "order_123",
    "payload": {
      "user_id": "user_123",
      "amount": 1000,
      "currency": "INR"
    },
    "timestamp": "2026-12-10T10:00:00Z"
  }'
```

Send the same request again to test duplicate detection. The second request returns the existing result instead of creating another payment record.

Or just use the dashboard at http://localhost:5173 — submit an event, then click **Send duplicate** to see the duplicate being blocked with the stored result.

---

## API endpoints

| Method | Endpoint | Purpose |
|---|---|---|
| `POST` | `/api/v1/events` | Submit a new event |
| `GET` | `/api/v1/events` | List events with filters and pagination |
| `GET` | `/api/v1/events/{event_id}` | Get event details and status |
| `GET` | `/api/v1/events/{event_id}/result` | Get the processing result |
| `POST` | `/api/v1/events/{event_id}/retry` | Retry a failed event |
| `POST` | `/api/v1/events/replay` | Replay events using filters |
| `GET` | `/api/v1/metrics` | Get processing metrics as JSON |
| `GET` | `/metrics` | Prometheus metrics |
| `GET` | `/health` | Health check |
| `GET` | `/ready` | Readiness check |
| `GET` | `/docs` | Swagger API documentation |

### Duplicate event behaviour

| Situation | Response |
|---|---|
| New event | `201 Created` |
| Same event ID and same payload | `200 OK` with the stored result |
| Same event ID but different payload | `409 Conflict` |
| Invalid event | `422 Unprocessable Entity` |
| Too many requests | `429 Too Many Requests` |

---

## Event lifecycle

```text
RECEIVED
   ↓
PENDING
   ↓
PROCESSING
   ↓
COMPLETED
```

If processing fails:

```text
PROCESSING → RETRYING → PROCESSING → COMPLETED
```

If retries are exhausted or the error is permanent:

```text
PROCESSING → DEAD_LETTER
```

### Retry delays

| Attempt | Delay before retry |
|---|---:|
| 1 | Immediate |
| 2 | 2 seconds |
| 3 | 4 seconds |
| 4 | 8 seconds |
| 5 | 16 seconds |

The maximum number of attempts is configurable. The default is 5.

---

## Failure handling

| Problem | What happens |
|---|---|
| Duplicate event | Stored result is returned; business logic does not run again |
| Concurrent duplicate events | Only one transaction commits the business effect |
| Worker crashes during processing | Transaction rolls back and Kafka redelivers the event |
| Kafka is unavailable | Event remains safely in the PostgreSQL outbox |
| Database is unavailable | Kafka offset is not committed, so the event can be redelivered |
| Application restarts | Stale `PROCESSING` events are recovered and retried |
| Temporary handler failure | Event is retried with exponential backoff |
| Permanent failure | Event moves to the dead-letter queue |
| Replay of a completed event | Event is skipped to prevent duplicate effects |

---

## Database tables

| Table | Purpose |
|---|---|
| `events` | Stores accepted events and their current status |
| `processed_events` | Stores idempotency records and processing results |
| `event_attempts` | Records every processing attempt |
| `dead_letter_events` | Stores permanently failed events |
| `event_handlers` | Stores registered event handlers |
| `outbox_events` | Stores events waiting to be published to Kafka |
| `payment_ledger` | Business record for `PAYMENT_COMPLETED` |
| `order_projections` | Business record for `ORDER_CREATED` |
| `replay_history` | Records replay requests and results |

Important constraints include:

- Unique `event_id` in `events`
- Unique `event_id` in `processed_events`
- Unique `event_id` in business tables
- Foreign keys between related records
- Indexes for status, event type, aggregate ID, and creation time

---

## Built-in event handlers

| Event type | Action |
|---|---|
| `PAYMENT_COMPLETED` | Validates the payment and creates one payment ledger record |
| `ORDER_CREATED` | Creates one order projection record |

New handlers can be registered in `app/handlers.py`.

A handler receives the database session and event. It writes its business effect using that session and must not commit directly. The processing service controls the transaction.

---

## Tests

Create a virtual environment and install the development dependencies:

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
```

Run the tests:

```bash
.venv/bin/python -m pytest -q
```

The tests cover:

- Event validation
- Duplicate ingestion
- Duplicate processing
- 100 concurrent deliveries of the same event
- Handler crash and transaction rollback
- Retry and dead-letter behaviour
- Event replay
- API behaviour
- Retry timing
- Error classification
- Event routing
- CORS for the frontend origin

Live PostgreSQL, Kafka, and Redis integration tests run when these environment variables are set:

```bash
TEST_POSTGRES_URL
TEST_KAFKA_BOOTSTRAP
TEST_REDIS_URL
```

Otherwise, those optional integration tests are skipped.

---

## Project structure

```text
.
├── app/
│   ├── api.py              # REST API endpoints
│   ├── config.py           # Environment configuration
│   ├── db.py               # Database setup
│   ├── errors.py           # Error classification
│   ├── handlers.py         # Event handlers and routing
│   ├── kafka_client.py     # Kafka producer and consumer
│   ├── logging_config.py   # Structured JSON logging
│   ├── main.py             # FastAPI application
│   ├── metrics.py          # Prometheus metrics
│   ├── models.py           # Database models
│   ├── rate_limit.py       # API rate limiting
│   ├── retry.py            # Retry and backoff logic
│   ├── schemas.py          # Request and response schemas
│   ├── services.py         # Ingestion and processing services
│   └── worker.py           # Background worker
├── frontend/               # React + TypeScript + Vite dashboard
│   ├── src/
│   │   ├── App.tsx         # Dashboard UI
│   │   ├── api.ts          # API client
│   │   └── styles.css      # Styling (light/dark)
│   ├── Dockerfile          # Build + nginx (proxies /api to the API)
│   └── nginx.conf
├── alembic/                # Database migrations
├── monitoring/             # Prometheus and Grafana configuration
├── tests/                  # Automated tests
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── requirements-dev.txt
└── README.md
```

---

## Security

- Configuration comes from environment variables.
- Production secrets are not hardcoded.
- Requests are validated with Pydantic.
- Event IDs and event types are sanitized.
- API rate limiting is enabled.
- CORS is restricted to the origins in `CORS_ORIGINS` (local frontend by default).
- Internal error details are written to logs instead of API responses.
- The application container runs as a non-root user.

Authentication and authorization are not included. Add an API gateway, JWT, or another access-control layer before exposing the service publicly.

---

## Observability

The project includes:

- Structured JSON logs
- Correlation IDs using the `x-correlation-id` header
- Event processing metrics
- Duplicate detection metrics
- Retry and failure metrics
- Processing latency metrics
- Prometheus metrics endpoint
- Provisioned Grafana dashboard

---

## Limitations

- This project provides at-least-once delivery, not exactly-once Kafka delivery.
- Effectively-once processing applies to business effects stored in PostgreSQL.
- Calls to external systems need their own idempotency keys.
- The Docker Compose setup uses single-node Kafka and PostgreSQL for development.
- Production deployment needs replication, backups, TLS, and proper secret management.
- Idempotency records expire after the configured TTL, which defaults to 30 days.
- API authentication and authorization must be added separately.

---

## Summary

This project demonstrates how to build a reliable event-processing system using:

- Transactional outbox
- Database-backed idempotency
- Atomic business transactions
- Kafka redelivery handling
- Exponential-backoff retries
- Dead-letter processing
- Event replay
- Metrics and structured logging
- A React dashboard connected to the real APIs

---

## Deployment

See [DEPLOYMENT.md](DEPLOYMENT.md) for making Evento live:

- **VPS (recommended):** `docker-compose.prod.yml` + Caddy HTTPS — the
  full stack on one small server, only ports 80/443 public.
- **Render:** `render.yaml` Blueprint (static frontend, API, worker,
  Postgres, Key Value) + external managed Kafka over SASL/TLS. Note the
  worker needs a paid Render plan; there is no free background worker.
- **No-card free:** `render-free.yaml` Blueprint — Render free static site
  + free web service running API and worker together
  (`EMBED_WORKER=true`), Aiven free Kafka, Neon free Postgres, Upstash
  free Redis. Sleeps when idle; see Option C in DEPLOYMENT.md.
