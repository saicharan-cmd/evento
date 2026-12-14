"""Independent, testable business handlers.

Contract: a handler receives (session, event) and writes its business effect
using that session WITHOUT committing. The processing service commits the
effect + processed_events row + status change atomically. Raising
PermanentError dead-letters; TransientError (or unknown) retries with backoff.
"""
from decimal import Decimal, InvalidOperation
from typing import Awaitable, Callable

from sqlalchemy.ext.asyncio import AsyncSession

from .errors import PermanentError
from .models import Event, OrderProjection, PaymentLedger

Handler = Callable[[AsyncSession, Event], Awaitable[dict]]


async def payment_completed(session: AsyncSession, event: Event) -> dict:
    p = event.payload or {}
    user_id, currency = p.get("user_id"), p.get("currency")
    try:
        amount = Decimal(str(p.get("amount")))
    except (InvalidOperation, TypeError):
        raise PermanentError("payload.amount must be a number")
    if not user_id or not isinstance(user_id, str):
        raise PermanentError("payload.user_id is required")
    if amount <= 0:
        raise PermanentError("payload.amount must be > 0")
    if not currency or len(str(currency)) != 3:
        raise PermanentError("payload.currency must be a 3-letter code")
    session.add(PaymentLedger(
        event_id=event.event_id, aggregate_id=event.aggregate_id,
        user_id=user_id, amount=amount, currency=str(currency).upper()))
    return {"ledger": "payment_ledger", "user_id": user_id,
            "amount": str(amount), "currency": str(currency).upper()}


async def order_created(session: AsyncSession, event: Event) -> dict:
    session.add(OrderProjection(
        event_id=event.event_id, aggregate_id=event.aggregate_id,
        data=event.payload or {}))
    return {"projection": "order_projections", "aggregate_id": event.aggregate_id}


class EventRouter:
    def __init__(self) -> None:
        self._handlers: dict[str, Handler] = {}

    def register(self, event_type: str, handler: Handler) -> None:
        self._handlers[event_type] = handler

    def get(self, event_type: str) -> Handler:
        handler = self._handlers.get(event_type)
        if handler is None:
            raise PermanentError(f"no handler registered for {event_type}")
        return handler

    def types(self) -> list[str]:
        return sorted(self._handlers)


def default_router() -> EventRouter:
    router = EventRouter()
    router.register("PAYMENT_COMPLETED", payment_completed)
    router.register("ORDER_CREATED", order_created)
    return router
