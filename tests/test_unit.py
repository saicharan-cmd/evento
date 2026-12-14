import pytest
from pydantic import ValidationError

from app.errors import PermanentError, TransientError, classify_error
from app.handlers import EventRouter, default_router
from app.retry import retry_delay
from app.schemas import EventIn


def test_retry_backoff_sequence():
    assert [retry_delay(n) for n in (1, 2, 3, 4)] == [2, 4, 8, 16]
    assert retry_delay(20, maximum=60) == 60
    with pytest.raises(ValueError):
        retry_delay(0)


def test_error_classification():
    assert classify_error(PermanentError("bad")) == "permanent"
    assert classify_error(ValueError("bad")) == "permanent"
    assert classify_error(TransientError("timeout")) == "transient"
    assert classify_error(ConnectionError("down")) == "transient"


def test_validation():
    e = EventIn(event_id="evt_1", event_type="payment_completed",
                aggregate_id="order_1", payload={})
    assert e.event_type == "PAYMENT_COMPLETED"
    with pytest.raises(ValidationError):
        EventIn(event_id="bad id!", event_type="X", aggregate_id="o")
    with pytest.raises(ValidationError):
        EventIn(event_type="not a type", aggregate_id="o")


def test_routing():
    router = default_router()
    assert "PAYMENT_COMPLETED" in router.types()
    with pytest.raises(PermanentError):
        router.get("UNKNOWN_TYPE")
    assert isinstance(EventRouter(), EventRouter)


def test_managed_database_url_normalization():
    from app.config import Settings
    s = Settings(database_url="postgres://u:p@host:5432/db?sslmode=require")
    assert s.database_url.startswith("postgresql+asyncpg://u:p@host:5432/db")
    assert "ssl=require" in s.database_url
    assert "sslmode" not in s.database_url


def test_kafka_sasl_kwargs():
    from app.config import Settings
    from app.kafka_client import kafka_client_kwargs
    local = kafka_client_kwargs(Settings())
    assert local["security_protocol"] == "PLAINTEXT"
    assert "sasl_plain_username" not in local
    managed = kafka_client_kwargs(Settings(
        kafka_security_protocol="SASL_SSL", kafka_sasl_mechanism="PLAIN",
        kafka_sasl_username="key", kafka_sasl_password="secret"))
    assert managed["security_protocol"] == "SASL_SSL"
    assert managed["sasl_mechanism"] == "PLAIN"
    assert managed["ssl_context"] is not None
    with pytest.raises(ValueError):
        kafka_client_kwargs(Settings(kafka_security_protocol="SASL_SSL"))


def test_embed_worker_default_off_and_env_parse(monkeypatch):
    from app.config import Settings
    assert Settings().embed_worker is False
    monkeypatch.setenv("EMBED_WORKER", "true")
    assert Settings().embed_worker is True


@pytest.mark.asyncio
async def test_supervised_worker_retries_instead_of_crashing():
    import asyncio
    from app.config import Settings
    from app.kafka_client import _supervised, worker_status

    calls = 0

    async def always_down(settings):
        nonlocal calls
        calls += 1
        raise ConnectionError("kafka unavailable")

    task = asyncio.create_task(_supervised("relay", always_down, Settings()))
    await asyncio.sleep(0.2)
    assert calls == 1
    assert worker_status["relay"] == "retrying"
    assert "kafka unavailable" in worker_status["last_error"]
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert worker_status["relay"] == "stopped"
