"""Kafka outbox relay + consumer.

Relay: publishes unpublished outbox rows, marks published only after broker
ack. A crash between ack and mark causes republication — safe, consumers are
idempotent.
Consumer: manual offset commit ONLY after process_event returns a durably
recorded outcome (completed / duplicate / retrying-with-next_retry_at /
dead_letter). If the DB is unreachable, the offset is not committed and
Kafka redelivers.
"""
import asyncio, json, logging, ssl

from sqlalchemy import select

from .config import Settings, get_settings
from .db import SessionFactory
from .logging_config import correlation_id_var, setup_logging
from .models import EventHandlerRecord, OutboxEvent, utcnow
from .services import due_retries, process_event, recover_stale_processing

log = logging.getLogger(__name__)

# Live worker status, surfaced honestly by /ready in embedded mode.
# "connected" only after the Kafka client actually started; a powered-off
# free-tier broker leaves this "retrying" while the API keeps serving.
worker_status: dict = {"mode": "separate", "relay": "stopped",
                       "consumer": "stopped", "last_error": None}


def kafka_client_kwargs(settings: Settings) -> dict:
    """Connection kwargs shared by producer and consumer.

    Local Docker Kafka is PLAINTEXT. Managed Kafka (Aiven, Confluent,
    Redpanda Cloud) sets KAFKA_SECURITY_PROTOCOL=SASL_SSL plus SASL
    username/password env vars; credentials never live in code.
    """
    kwargs: dict = {"bootstrap_servers": settings.kafka_bootstrap_servers,
                    "security_protocol": settings.kafka_security_protocol}
    if settings.kafka_security_protocol in ("SSL", "SASL_SSL"):
        ctx = ssl.create_default_context(
            cafile=settings.kafka_ssl_cafile or None)
        if settings.kafka_ssl_ca_pem:
            # Managed brokers like Aiven present a project-CA chain that
            # the system trust store rejects; load the PEM from env.
            pem = settings.kafka_ssl_ca_pem.replace("\\n", "\n")
            ctx.load_verify_locations(cadata=pem)
        kwargs["ssl_context"] = ctx
    if settings.kafka_security_protocol in ("SASL_PLAINTEXT", "SASL_SSL"):
        if not settings.kafka_sasl_username or not settings.kafka_sasl_password:
            raise ValueError(
                "KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD are required "
                f"when KAFKA_SECURITY_PROTOCOL={settings.kafka_security_protocol}")
        kwargs.update(
            sasl_mechanism=settings.kafka_sasl_mechanism,
            sasl_plain_username=settings.kafka_sasl_username,
            sasl_plain_password=settings.kafka_sasl_password)
    return kwargs


async def relay_once(producer, factory=SessionFactory,
                     settings: Settings | None = None, limit: int = 100) -> int:
    settings = settings or get_settings()
    async with factory() as session:
        q = (select(OutboxEvent).where(OutboxEvent.published_at.is_(None))
             .order_by(OutboxEvent.created_at).limit(limit))
        if session.bind and session.bind.dialect.name == "postgresql":
            q = q.with_for_update(skip_locked=True)
        rows = list((await session.scalars(q)).all())
        published = 0
        for row in rows:
            row.publish_attempts += 1
            await producer.send_and_wait(
                row.topic, key=row.message_key.encode(),
                value=json.dumps(row.payload).encode())
            row.published_at = utcnow()  # only after broker ack
            published += 1
        await session.commit()
        return published


async def consume_loop(settings: Settings) -> None:
    from aiokafka import AIOKafkaConsumer
    consumer = AIOKafkaConsumer(
        settings.kafka_topic, group_id=settings.kafka_consumer_group,
        enable_auto_commit=False, auto_offset_reset="earliest",
        **kafka_client_kwargs(settings))
    await consumer.start()
    worker_status["consumer"] = "connected"
    try:
        async for msg in consumer:
            try:
                data = json.loads(msg.value)
                correlation_id_var.set(data.get("correlation_id") or "-")
                outcome = await process_event(SessionFactory, data["event_id"],
                                              settings=settings)
                log.info("processed %s", outcome,
                         extra={"event_id": data["event_id"]})
                await consumer.commit()  # after durable DB outcome only
            except Exception:
                log.exception("processing failed; offset NOT committed, will redeliver")
                await asyncio.sleep(1)
    finally:
        await consumer.stop()


async def relay_loop(settings: Settings) -> None:
    from aiokafka import AIOKafkaProducer
    producer = AIOKafkaProducer(acks="all", enable_idempotence=True,
                                **kafka_client_kwargs(settings))
    await producer.start()
    worker_status["relay"] = "connected"
    try:
        while True:
            try:
                async with SessionFactory() as session:
                    await due_retries(session, settings)
                    await recover_stale_processing(session, settings)
                await relay_once(producer, settings=settings)
            except Exception:
                log.exception("relay iteration failed; accepted events stay in outbox")
            await asyncio.sleep(settings.outbox_poll_seconds)
    finally:
        await producer.stop()


async def seed_handlers() -> None:
    from .handlers import default_router
    async with SessionFactory() as session:
        for event_type in default_router().types():
            exists = await session.scalar(select(EventHandlerRecord).where(
                EventHandlerRecord.event_type == event_type))
            if exists is None:
                session.add(EventHandlerRecord(
                    event_type=event_type, handler_name=f"app.handlers:{event_type.lower()}"))
        await session.commit()


async def _supervised(name: str, factory, settings: Settings) -> None:
    """Run one worker loop forever, retrying with backoff.

    Kafka being down at boot (e.g. Aiven free tier powered off after idle)
    must never crash the API in embedded mode: accepted events wait safely
    in the outbox / stay PENDING until the broker returns.
    """
    delay = 2.0
    while True:
        try:
            worker_status[name] = "connecting"
            await factory(settings)
            worker_status[name] = "stopped"
            log.warning("%s loop exited; restarting", name)
        except asyncio.CancelledError:
            worker_status[name] = "stopped"
            raise
        except Exception as exc:
            worker_status[name] = "retrying"
            worker_status["last_error"] = f"{type(exc).__name__}: {exc}"[:300]
            log.exception("%s loop failed; retrying in %.0fs", name, delay)
        try:
            await asyncio.sleep(delay)
        except asyncio.CancelledError:
            worker_status[name] = "stopped"
            raise
        delay = min(delay * 2, 60.0)


async def run_worker_supervised(settings: Settings, mode: str = "separate") -> None:
    """Seed handlers (retrying while DB warms up) + supervised relay/consumer."""
    worker_status["mode"] = mode
    while True:
        try:
            await seed_handlers()
            break
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            worker_status["last_error"] = f"{type(exc).__name__}: {exc}"[:300]
            log.exception("seed_handlers failed; retrying in 5s")
            await asyncio.sleep(5)
    await asyncio.gather(_supervised("relay", relay_loop, settings),
                         _supervised("consumer", consume_loop, settings))


async def run_worker() -> None:
    settings = get_settings()
    setup_logging(settings.log_level)
    await run_worker_supervised(settings, mode="separate")
