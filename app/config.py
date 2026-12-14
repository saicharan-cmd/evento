from functools import lru_cache
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    app_name: str = "evento"
    environment: str = "development"
    database_url: str = "postgresql+asyncpg://events:events_dev_password@localhost:5432/events"
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "events"
    kafka_consumer_group: str = "event-processors"
    # Managed Kafka (Aiven / Confluent / Redpanda Cloud) needs SASL + TLS.
    # Local Docker Kafka stays PLAINTEXT with no credentials.
    kafka_security_protocol: str = "PLAINTEXT"  # PLAINTEXT | SSL | SASL_PLAINTEXT | SASL_SSL
    kafka_sasl_mechanism: str = "SCRAM-SHA-256"  # PLAIN | SCRAM-SHA-256 | SCRAM-SHA-512
    kafka_sasl_username: str = ""
    kafka_sasl_password: str = ""
    kafka_ssl_cafile: str = ""  # optional CA bundle path for managed brokers
    # Aiven uses a project CA (self-signed chain); paste its PEM here when
    # there is no CA file in the image (e.g. Render). Literal \n is accepted.
    kafka_ssl_ca_pem: str = ""
    redis_url: str = "redis://localhost:6379/0"
    max_retry_attempts: int = 5
    retry_base_delay_seconds: float = 2.0
    retry_max_delay_seconds: float = 60.0
    retry_jitter_seconds: float = 0.0
    idempotency_ttl_days: int = 30
    rate_limit_per_minute: int = 600
    # Comma-separated browser origins allowed to call the API (React dev
    # server / deployed frontend). In Docker the frontend proxies via
    # nginx, so CORS is mainly for split frontend/API deployments.
    cors_origins: str = "http://localhost:5173,http://127.0.0.1:5173,http://localhost:5174,http://127.0.0.1:5174"
    outbox_poll_seconds: float = 1.0
    stale_processing_seconds: int = 300
    log_level: str = "INFO"
    # EMBED_WORKER=true runs the outbox relay + Kafka consumer inside the
    # API process (free-tier single-service deploys). Default off: run the
    # separate worker (python -m app.worker) in Docker/VPS/paid deploys so
    # the worker is never duplicated.
    embed_worker: bool = False

    @property
    def cors_origin_list(self) -> list[str]:
        return [o.strip() for o in self.cors_origins.split(",") if o.strip()]

    @field_validator("database_url")
    @classmethod
    def _normalize_database_url(cls, v: str) -> str:
        """Accept managed-Postgres URLs (Render/Neon give postgres://...).

        SQLAlchemy's async engine needs the asyncpg driver named explicitly,
        and asyncpg wants `ssl=` instead of libpq's `sslmode=`.
        """
        if v.startswith("postgres://"):
            v = "postgresql+asyncpg://" + v[len("postgres://"):]
        elif v.startswith("postgresql://"):
            v = "postgresql+asyncpg://" + v[len("postgresql://"):]
        parts = urlsplit(v)
        if parts.query:
            query = [(k, val) for k, val in parse_qsl(parts.query)
                     if k not in ("sslmode", "channel_binding")]
            sslmode = dict(parse_qsl(parts.query)).get("sslmode")
            if sslmode in ("require", "verify-ca", "verify-full"):
                query.append(("ssl", "require"))
            v = urlunsplit(parts._replace(query=urlencode(query)))
        return v

    @field_validator("kafka_security_protocol")
    @classmethod
    def _check_kafka_protocol(cls, v: str) -> str:
        v = v.strip().upper()
        if v not in ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"):
            raise ValueError(
                "KAFKA_SECURITY_PROTOCOL must be PLAINTEXT, SSL, "
                "SASL_PLAINTEXT or SASL_SSL")
        return v


@lru_cache
def get_settings() -> Settings:
    return Settings()
