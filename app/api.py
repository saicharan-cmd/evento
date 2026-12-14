from fastapi import APIRouter, Depends, HTTPException, Query, Request
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from .config import get_settings
from .db import get_session
from .logging_config import correlation_id_var
from .models import Event, EventStatus, ProcessedEvent
from .schemas import EventIn, ReplayIn
from .services import event_dict, ingest, metrics_summary, replay, requeue

router = APIRouter(prefix="/api/v1", tags=["events"])


@router.post("/events", status_code=201)
async def create_event(data: EventIn, request: Request,
                       session: AsyncSession = Depends(get_session)):
    try:
        body, created = await ingest(session, data, correlation_id_var.get())
    except ValueError as exc:
        raise HTTPException(409, str(exc))
    if not created:
        request.scope["state"] = getattr(request, "state", None)
        from fastapi.responses import JSONResponse
        return JSONResponse(body, status_code=200)
    return body


@router.get("/events")
async def list_events(status: str | None = None, event_type: str | None = None,
                      aggregate_id: str | None = None,
                      limit: int = Query(50, ge=1, le=500),
                      offset: int = Query(0, ge=0),
                      session: AsyncSession = Depends(get_session)):
    q = select(Event)
    if status:
        q = q.where(Event.status == status.upper())
    if event_type:
        q = q.where(Event.event_type == event_type.upper())
    if aggregate_id:
        q = q.where(Event.aggregate_id == aggregate_id)
    total = await session.scalar(select(func.count()).select_from(q.subquery()))
    rows = (await session.scalars(
        q.order_by(Event.created_at.desc()).limit(limit).offset(offset))).all()
    return {"total": total, "limit": limit, "offset": offset,
            "items": [event_dict(e) for e in rows]}


async def _get_event(session, event_id) -> Event:
    event = await session.scalar(select(Event).where(Event.event_id == event_id))
    if event is None:
        raise HTTPException(404, "event not found")
    return event


@router.get("/events/{event_id}")
async def get_event(event_id: str, session: AsyncSession = Depends(get_session)):
    event = await _get_event(session, event_id)
    processed = await session.scalar(select(ProcessedEvent).where(
        ProcessedEvent.event_id == event_id))
    return event_dict(event, result=processed.result if processed else None)


@router.get("/events/{event_id}/result")
async def get_result(event_id: str, session: AsyncSession = Depends(get_session)):
    event = await _get_event(session, event_id)
    processed = await session.scalar(select(ProcessedEvent).where(
        ProcessedEvent.event_id == event_id))
    if processed is None:
        raise HTTPException(404, f"no result yet; status={event.status}")
    return {"event_id": event_id, "status": event.status, "result": processed.result}


@router.post("/events/{event_id}/retry")
async def retry_event(event_id: str, session: AsyncSession = Depends(get_session)):
    event = await _get_event(session, event_id)
    if event.status == EventStatus.COMPLETED.value:
        return {"event_id": event_id, "status": event.status,
                "detail": "already completed; retry is a no-op"}
    await requeue(session, event, get_settings())
    await session.commit()
    return {"event_id": event_id, "status": EventStatus.PENDING.value,
            "detail": "requeued via outbox"}


@router.post("/events/replay")
async def replay_events(data: ReplayIn, session: AsyncSession = Depends(get_session)):
    return await replay(session, data)


@router.get("/metrics")
async def metrics(session: AsyncSession = Depends(get_session)):
    return await metrics_summary(session)
