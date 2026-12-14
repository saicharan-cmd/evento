import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import text

from .api import router
from .config import get_settings
from .db import SessionFactory
from .kafka_client import run_worker_supervised, worker_status
from .logging_config import correlation_id_var, new_correlation_id, setup_logging
from .rate_limit import RateLimiter

settings = get_settings()
setup_logging(settings.log_level)
log = logging.getLogger(__name__)
limiter = RateLimiter(settings.redis_url, settings.rate_limit_per_minute)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """EMBED_WORKER=true: run relay + consumer as background tasks in this
    process (free-tier single web service). Default off, so Docker/VPS/paid
    deploys keep the separate worker and never duplicate it. Kafka being
    down at boot does not block startup; the supervised loops retry."""
    task = None
    if settings.embed_worker:
        log.info("EMBED_WORKER=true: starting embedded relay + consumer")
        task = asyncio.create_task(
            run_worker_supervised(settings, mode="embedded"))
    try:
        yield
    finally:
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            log.info("embedded worker stopped")


app = FastAPI(title="Evento",
              description="Directly connected to events. An idempotent event "
                          "processing engine: at-least-once delivery, "
                          "effectively-once business effects within the "
                          "database boundary.",
              version="1.0.0", lifespan=lifespan)
app.include_router(router)
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origin_list,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Content-Type", "x-correlation-id"],
    expose_headers=["x-correlation-id"],
)


@app.middleware("http")
async def correlation_and_rate_limit(request: Request, call_next):
    cid = request.headers.get("x-correlation-id") or new_correlation_id()
    correlation_id_var.set(cid)
    if request.method != "OPTIONS" and request.url.path.startswith("/api/"):
        client = request.client.host if request.client else "unknown"
        if not await limiter.allow(client):
            return JSONResponse({"detail": "rate limit exceeded"}, status_code=429,
                                headers={"x-correlation-id": cid})
    try:
        response = await call_next(request)
    except Exception:
        log.exception("unhandled error")
        return JSONResponse({"detail": "internal server error"}, status_code=500,
                            headers={"x-correlation-id": cid})
    response.headers["x-correlation-id"] = cid
    return response


@app.get("/", tags=["ops"])
async def root():
    return {"app": "Evento", "tagline": "Directly connected to events",
            "docs": "/docs", "health": "/health", "ready": "/ready",
            "events": "/api/v1/events"}


@app.get("/health", tags=["ops"])
async def health():
    return {"status": "ok"}


@app.get("/ready", tags=["ops"])
async def ready():
    try:
        async with SessionFactory() as session:
            await session.execute(text("SELECT 1"))
    except Exception:
        return JSONResponse({"status": "not ready", "database": "unavailable"},
                            status_code=503)
    body = {"status": "ready", "database": "ok"}
    if settings.embed_worker:
        # Honest readiness: API + DB up but Kafka unreachable means events
        # are accepted and stay PENDING until the broker returns.
        body["worker"] = dict(worker_status)
        if worker_status["relay"] != "connected" or \
                worker_status["consumer"] != "connected":
            body["status"] = "degraded"
            body["kafka"] = "unavailable; events accepted, processing pending"
            return JSONResponse(body, status_code=503)
        body["kafka"] = "connected"
    return body


@app.get("/metrics", tags=["ops"], include_in_schema=False)
async def prometheus_metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
