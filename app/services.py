import asyncio, logging, time, uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .config import Settings, get_settings
from .errors import classify_error
from .handlers import EventRouter, default_router
from .metrics import DUPLICATES, EVENTS_PROCESSED, EVENTS_RECEIVED, FAILURES, PROCESSING_LATENCY, RETRIES
from .models import (DeadLetterEvent, Event, EventAttempt, EventStatus,
                     OutboxEvent, ProcessedEvent, ReplayHistory, utcnow)
from .retry import retry_delay
from .schemas import EventIn, ReplayIn

log = logging.getLogger(__name__)


def _aware(dt):
    return dt if dt is None or dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def event_dict(e: Event, duplicate: bool = False, result=None) -> dict:
    return {"event_id": e.event_id, "event_type": e.event_type,
            "aggregate_id": e.aggregate_id, "payload": e.payload,
            "status": e.status, "retry_count": e.retry_count,
            "duplicate": duplicate, "result": result,
            "created_at": _aware(e.created_at).isoformat() if e.created_at else None,
            "updated_at": _aware(e.updated_at).isoformat() if e.updated_at else None}


async def ingest(session: AsyncSession, data: EventIn, correlation_id: str,
                 settings: Settings | None = None) -> tuple[dict, bool]:
    """Insert event + outbox atomically. Duplicate event_id returns the
    existing event (and stored result) with no new outbox row."""
    settings = settings or get_settings()
    event_id = data.event_id or f"evt_{uuid.uuid4().hex}"
    event = Event(event_id=event_id, event_type=data.event_type,
                  aggregate_id=data.aggregate_id, payload=data.payload,
                  status=EventStatus.PENDING.value, correlation_id=correlation_id,
                  event_timestamp=data.timestamp)
    session.add(event)
    session.add(OutboxEvent(
        event_id=event_id, topic=settings.kafka_topic,
        message_key=data.aggregate_id,
        payload={"event_id": event_id, "event_type": data.event_type,
                 "aggregate_id": data.aggregate_id, "payload": data.payload,
                 "correlation_id": correlation_id}))
    try:
        await session.commit()
    except IntegrityError:
        await session.rollback()
        existing = await session.scalar(select(Event).where(Event.event_id == event_id))
        if existing is None:
            raise
        if (existing.event_type != data.event_type
                or existing.aggregate_id != data.aggregate_id
                or existing.payload != data.payload):
            raise ValueError("event_id already exists with a different payload")
        processed = await session.scalar(
            select(ProcessedEvent).where(ProcessedEvent.event_id == event_id))
        DUPLICATES.labels(existing.event_type).inc()
        return event_dict(existing, duplicate=True,
                          result=processed.result if processed else None), False
    EVENTS_RECEIVED.labels(data.event_type).inc()
    log.info("event accepted", extra={"event_id": event_id, "event_type": data.event_type})
    return event_dict(event), True


async def _record_failure(factory, event_id, attempt, exc, settings) -> dict:
    kind = classify_error(exc)
    async with factory() as s:
        event = await s.scalar(select(Event).where(Event.event_id == event_id))
        if event is None:
            return {"event_id": event_id, "outcome": "missing"}
        if event.status == EventStatus.COMPLETED.value:
            return {"event_id": event_id, "outcome": "duplicate"}
        event.retry_count = attempt
        event.last_error = f"{type(exc).__name__}: {exc}"[:2000]
        s.add(EventAttempt(event_id=event_id, attempt_number=attempt,
                           outcome=f"{kind}_failure", error=event.last_error))
        FAILURES.labels(event.event_type, kind).inc()
        if kind == "permanent" or attempt >= settings.max_retry_attempts:
            event.status = EventStatus.DEAD_LETTER.value
            event.next_retry_at = None
            exists = await s.scalar(select(DeadLetterEvent).where(
                DeadLetterEvent.event_id == event_id))
            if exists is None:
                s.add(DeadLetterEvent(event_id=event_id, reason=event.last_error,
                                      attempts=attempt))
            outcome = "dead_letter"
        else:
            delay = retry_delay(attempt, settings.retry_base_delay_seconds,
                                settings.retry_max_delay_seconds,
                                settings.retry_jitter_seconds)
            event.status = EventStatus.RETRYING.value
            event.next_retry_at = utcnow() + timedelta(seconds=delay)
            RETRIES.labels(event.event_type).inc()
            outcome = "retrying"
        await s.commit()
        return {"event_id": event_id, "outcome": outcome, "attempt": attempt,
                "error": event.last_error}


async def process_event(factory: async_sessionmaker, event_id: str,
                        router: EventRouter | None = None,
                        settings: Settings | None = None) -> dict:
    """Effectively-once processing: handler effect + processed_events row +
    COMPLETED status commit in ONE transaction. Unique constraints on
    processed_events.event_id and the business tables make concurrent
    duplicates produce exactly one committed effect; losers roll back and
    return the winner's stored result."""
    router = router or default_router()
    settings = settings or get_settings()
    started = time.perf_counter()
    for lock_try in range(50):
        try:
            async with factory() as s:
                event = await s.scalar(select(Event).where(Event.event_id == event_id))
                if event is None:
                    return {"event_id": event_id, "outcome": "missing"}
                processed = await s.scalar(select(ProcessedEvent).where(
                    ProcessedEvent.event_id == event_id))
                if processed is not None:
                    if processed.expires_at is None or _aware(processed.expires_at) > utcnow():
                        DUPLICATES.labels(event.event_type).inc()
                        return {"event_id": event_id, "outcome": "duplicate",
                                "result": processed.result}
                    await s.delete(processed)  # expired idempotency record; business-table uniques still guard effects
                    await s.flush()
                if event.status == EventStatus.DEAD_LETTER.value:
                    return {"event_id": event_id, "outcome": "dead_letter"}
                attempt = event.retry_count + 1
                event.status = EventStatus.PROCESSING.value
                handler = router.get(event.event_type)
                result = await handler(s, event)
                s.add(ProcessedEvent(
                    event_id=event_id, result=result,
                    expires_at=utcnow() + timedelta(days=settings.idempotency_ttl_days)))
                s.add(EventAttempt(event_id=event_id, attempt_number=attempt,
                                   outcome="success"))
                event.status = EventStatus.COMPLETED.value
                event.retry_count = attempt
                event.next_retry_at = None
                event.last_error = None
                await s.commit()
                EVENTS_PROCESSED.labels(event.event_type, "completed").inc()
                PROCESSING_LATENCY.labels(event.event_type).observe(time.perf_counter() - started)
                return {"event_id": event_id, "outcome": "completed", "result": result}
        except IntegrityError:
            # Concurrent winner committed first (or business effect already exists).
            async with factory() as s:
                processed = await s.scalar(select(ProcessedEvent).where(
                    ProcessedEvent.event_id == event_id))
                event = await s.scalar(select(Event).where(Event.event_id == event_id))
                if processed is not None:
                    if event is not None:
                        DUPLICATES.labels(event.event_type).inc()
                    return {"event_id": event_id, "outcome": "duplicate",
                            "result": processed.result}
            await asyncio.sleep(0.02)  # winner not yet visible; retry read/process
            continue
        except OperationalError as exc:
            if "locked" in str(exc).lower() or "deadlock" in str(exc).lower():
                await asyncio.sleep(0.02 * (lock_try + 1))
                continue
            attempt = await _current_attempt(factory, event_id)
            return await _record_failure(factory, event_id, attempt, exc, settings)
        except Exception as exc:  # handler failure: whole txn rolled back above
            attempt = await _current_attempt(factory, event_id)
            return await _record_failure(factory, event_id, attempt, exc, settings)
    raise RuntimeError(f"could not process {event_id}: persistent lock contention")


async def _current_attempt(factory, event_id) -> int:
    async with factory() as s:
        event = await s.scalar(select(Event).where(Event.event_id == event_id))
        return (event.retry_count + 1) if event else 1


async def requeue(session: AsyncSession, event: Event, settings: Settings) -> None:
    """Reset a failed/dead-letter event for another run via the outbox.
    Completed events are never requeued, so replay cannot duplicate effects."""
    event.status = EventStatus.PENDING.value
    event.retry_count = 0
    event.next_retry_at = None
    dlq = await session.scalar(select(DeadLetterEvent).where(
        DeadLetterEvent.event_id == event.event_id))
    if dlq is not None:
        await session.delete(dlq)
    session.add(OutboxEvent(
        event_id=event.event_id, topic=settings.kafka_topic,
        message_key=event.aggregate_id,
        payload={"event_id": event.event_id, "event_type": event.event_type,
                 "aggregate_id": event.aggregate_id, "payload": event.payload,
                 "correlation_id": event.correlation_id}))


async def replay(session: AsyncSession, data: ReplayIn,
                 settings: Settings | None = None) -> dict:
    settings = settings or get_settings()
    q = select(Event)
    if data.status:
        q = q.where(Event.status == data.status.upper())
    if data.event_type:
        q = q.where(Event.event_type == data.event_type.upper())
    if data.from_time:
        q = q.where(Event.created_at >= data.from_time)
    if data.to_time:
        q = q.where(Event.created_at <= data.to_time)
    events = list((await session.scalars(q.order_by(Event.created_at).limit(data.limit))).all())
    requeued = skipped = 0
    for event in events:
        if event.status == EventStatus.COMPLETED.value:
            skipped += 1  # no-op: replay must not duplicate business effects
            continue
        await requeue(session, event, settings)
        requeued += 1
    session.add(ReplayHistory(filters=data.model_dump(mode="json"),
                              matched=len(events), requeued=requeued,
                              skipped_completed=skipped))
    await session.commit()
    return {"matched": len(events), "requeued": requeued, "skipped_completed": skipped}


async def recover_stale_processing(session: AsyncSession, settings: Settings) -> int:
    """Restart safety: events left in PROCESSING by a crashed consumer are
    returned to PENDING and requeued (idempotency makes reprocessing safe)."""
    cutoff = utcnow() - timedelta(seconds=settings.stale_processing_seconds)
    events = list((await session.scalars(select(Event).where(
        Event.status == EventStatus.PROCESSING.value,
        Event.updated_at < cutoff))).all())
    for event in events:
        await requeue(session, event, settings)
    await session.commit()
    return len(events)


async def due_retries(session: AsyncSession, settings: Settings, limit: int = 100) -> int:
    events = list((await session.scalars(select(Event).where(
        Event.status == EventStatus.RETRYING.value,
        Event.next_retry_at <= utcnow()).limit(limit))).all())
    for event in events:
        event.status = EventStatus.PENDING.value
        event.next_retry_at = None
        session.add(OutboxEvent(
            event_id=event.event_id, topic=settings.kafka_topic,
            message_key=event.aggregate_id,
            payload={"event_id": event.event_id, "event_type": event.event_type,
                     "aggregate_id": event.aggregate_id, "payload": event.payload,
                     "correlation_id": event.correlation_id}))
    await session.commit()
    return len(events)


async def metrics_summary(session: AsyncSession) -> dict:
    rows = (await session.execute(
        select(Event.status, func.count()).group_by(Event.status))).all()
    by_status = {s.value: 0 for s in EventStatus}
    by_status.update({k: v for k, v in rows})
    return {"events_by_status": by_status,
            "processed": await session.scalar(select(func.count()).select_from(ProcessedEvent)),
            "dead_letter": await session.scalar(select(func.count()).select_from(DeadLetterEvent)),
            "outbox_unpublished": await session.scalar(select(func.count()).select_from(
                OutboxEvent).where(OutboxEvent.published_at.is_(None)))}
