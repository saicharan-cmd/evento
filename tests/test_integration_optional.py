"""Live-infra integration tests: run only when the corresponding env URL is
set (e.g. inside docker compose). Skipped otherwise — never faked."""
import os

import pytest


@pytest.mark.asyncio
@pytest.mark.skipif(not os.getenv("TEST_POSTGRES_URL"), reason="TEST_POSTGRES_URL not set")
async def test_postgres_roundtrip():
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
    from app.models import Base
    from app.schemas import EventIn
    from app.services import ingest, process_event
    engine = create_async_engine(os.environ["TEST_POSTGRES_URL"])
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with factory() as s:
        await ingest(s, EventIn(event_id="evt_pg_1", event_type="ORDER_CREATED",
                                aggregate_id="order_pg", payload={}), "corr")
    assert (await process_event(factory, "evt_pg_1"))["outcome"] in ("completed", "duplicate")
    await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.skipif(not os.getenv("TEST_KAFKA_BOOTSTRAP"), reason="TEST_KAFKA_BOOTSTRAP not set")
async def test_kafka_publish_consume():
    import json
    from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
    producer = AIOKafkaProducer(bootstrap_servers=os.environ["TEST_KAFKA_BOOTSTRAP"])
    await producer.start()
    await producer.send_and_wait("events-test", b'{"event_id": "evt_k1"}')
    await producer.stop()
    consumer = AIOKafkaConsumer("events-test", bootstrap_servers=os.environ["TEST_KAFKA_BOOTSTRAP"],
                                group_id="test-group", auto_offset_reset="earliest",
                                consumer_timeout_ms=10000)
    await consumer.start()
    msg = await consumer.getone()
    assert json.loads(msg.value)["event_id"] == "evt_k1"
    await consumer.stop()


@pytest.mark.asyncio
@pytest.mark.skipif(not os.getenv("TEST_REDIS_URL"), reason="TEST_REDIS_URL not set")
async def test_redis_rate_limiter():
    from app.rate_limit import RateLimiter
    limiter = RateLimiter(os.environ["TEST_REDIS_URL"], per_minute=2)
    assert await limiter.allow("test-client")
