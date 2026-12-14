import asyncio

import pytest
from sqlalchemy import func, select

from app.errors import PermanentError, TransientError
from app.handlers import EventRouter, payment_completed
from app.models import (DeadLetterEvent, Event, OutboxEvent, PaymentLedger,
                        ProcessedEvent)
from app.schemas import EventIn, ReplayIn
from app.services import ingest, process_event, replay

PAYMENT = dict(event_id="evt_10001", event_type="PAYMENT_COMPLETED",
               aggregate_id="order_123",
               payload={"user_id": "user_123", "amount": 1000, "currency": "INR"})


async def _ingest(factory, settings, **over):
    data = EventIn(**{**PAYMENT, **over})
    async with factory() as s:
        return await ingest(s, data, "corr-1", settings)


async def _count(factory, model):
    async with factory() as s:
        return await s.scalar(select(func.count()).select_from(model))


@pytest.mark.asyncio
async def test_ingest_creates_event_and_outbox_atomically(factory, settings):
    body, created = await _ingest(factory, settings)
    assert created and body["status"] == "PENDING"
    assert await _count(factory, Event) == 1
    assert await _count(factory, OutboxEvent) == 1


@pytest.mark.asyncio
async def test_duplicate_ingest_no_new_outbox(factory, settings):
    await _ingest(factory, settings)
    body, created = await _ingest(factory, settings)
    assert not created and body["duplicate"] is True
    assert await _count(factory, Event) == 1
    assert await _count(factory, OutboxEvent) == 1
    with pytest.raises(ValueError):
        await _ingest(factory, settings, payload={"user_id": "x", "amount": 1, "currency": "INR"})


@pytest.mark.asyncio
async def test_process_then_duplicate_returns_stored_result(factory, settings):
    await _ingest(factory, settings)
    first = await process_event(factory, "evt_10001", settings=settings)
    second = await process_event(factory, "evt_10001", settings=settings)
    assert first["outcome"] == "completed"
    assert second["outcome"] == "duplicate"
    assert second["result"] == first["result"]
    assert await _count(factory, PaymentLedger) == 1
    assert await _count(factory, ProcessedEvent) == 1


@pytest.mark.asyncio
async def test_100_concurrent_same_event_one_business_effect(factory, settings):
    await _ingest(factory, settings)
    outcomes = await asyncio.gather(*[
        process_event(factory, "evt_10001", settings=settings) for _ in range(100)])
    assert sum(o["outcome"] == "completed" for o in outcomes) == 1
    assert all(o["outcome"] in ("completed", "duplicate") for o in outcomes)
    assert await _count(factory, PaymentLedger) == 1
    assert await _count(factory, ProcessedEvent) == 1


@pytest.mark.asyncio
async def test_concurrent_duplicate_ingest(factory, settings):
    results = await asyncio.gather(*[_ingest(factory, settings) for _ in range(20)],
                                   return_exceptions=True)
    created = [r for r in results if not isinstance(r, Exception) and r[1]]
    assert len(created) == 1
    assert await _count(factory, Event) == 1
    assert await _count(factory, OutboxEvent) == 1


@pytest.mark.asyncio
async def test_handler_failure_rolls_back_effect(factory, settings):
    """Crash/failure mid-handler: no partial business effect, no processed row."""
    await _ingest(factory, settings)

    async def crashing(session, event):
        await payment_completed(session, event)  # writes ledger...
        raise TransientError("consumer crashed")  # ...then dies before commit

    router = EventRouter(); router.register("PAYMENT_COMPLETED", crashing)
    outcome = await process_event(factory, "evt_10001", router=router, settings=settings)
    assert outcome["outcome"] == "retrying"
    assert await _count(factory, PaymentLedger) == 0
    assert await _count(factory, ProcessedEvent) == 0
    # Redelivery with healthy handler succeeds exactly once.
    assert (await process_event(factory, "evt_10001", settings=settings))["outcome"] == "completed"
    assert await _count(factory, PaymentLedger) == 1


@pytest.mark.asyncio
async def test_transient_retries_then_dead_letter(factory, settings):
    await _ingest(factory, settings)
    router = EventRouter()

    async def always_down(session, event):
        raise TransientError("downstream timeout")
    router.register("PAYMENT_COMPLETED", always_down)
    outcomes = [(await process_event(factory, "evt_10001", router=router,
                                     settings=settings))["outcome"] for _ in range(3)]
    assert outcomes == ["retrying", "retrying", "dead_letter"]  # max=3 in fixture
    assert await _count(factory, DeadLetterEvent) == 1
    async with factory() as s:
        event = await s.scalar(select(Event))
        assert event.status == "DEAD_LETTER" and event.retry_count == 3


@pytest.mark.asyncio
async def test_permanent_error_dead_letters_immediately(factory, settings):
    await _ingest(factory, settings, payload={"amount": -5})
    outcome = await process_event(factory, "evt_10001", settings=settings)
    assert outcome["outcome"] == "dead_letter"
    assert await _count(factory, PaymentLedger) == 0


@pytest.mark.asyncio
async def test_unknown_event_type_dead_letters(factory, settings):
    await _ingest(factory, settings, event_type="SOMETHING_ELSE")
    assert (await process_event(factory, "evt_10001", settings=settings))["outcome"] == "dead_letter"


@pytest.mark.asyncio
async def test_replay_completed_is_noop_and_failed_requeues(factory, settings):
    await _ingest(factory, settings)
    await process_event(factory, "evt_10001", settings=settings)
    async with factory() as s:
        result = await replay(s, ReplayIn(event_type="PAYMENT_COMPLETED"), settings)
    assert result == {"matched": 1, "requeued": 0, "skipped_completed": 1}
    assert await _count(factory, PaymentLedger) == 1
    # Failed event requeues via outbox.
    await _ingest(factory, settings, event_id="evt_2", aggregate_id="order_2",
                  payload={"amount": -1})
    await process_event(factory, "evt_2", settings=settings)  # -> DLQ
    async with factory() as s:
        result = await replay(s, ReplayIn(status="DEAD_LETTER"), settings)
    assert result["requeued"] == 1
    async with factory() as s:
        event = await s.scalar(select(Event).where(Event.event_id == "evt_2"))
        assert event.status == "PENDING" and event.retry_count == 0
    assert await _count(factory, DeadLetterEvent) == 0


@pytest.mark.asyncio
async def test_order_handler(factory, settings):
    await _ingest(factory, settings, event_id="evt_o1", event_type="ORDER_CREATED",
                  payload={"total": 42})
    assert (await process_event(factory, "evt_o1", settings=settings))["outcome"] == "completed"
    assert (await process_event(factory, "evt_o1", settings=settings))["outcome"] == "duplicate"
