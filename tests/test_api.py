import pytest
from httpx import ASGITransport, AsyncClient

from app import main as main_module
from app.db import get_session
from app.services import process_event

PAYMENT = {"event_id": "evt_10001", "event_type": "PAYMENT_COMPLETED",
           "aggregate_id": "order_123",
           "payload": {"user_id": "user_123", "amount": 1000, "currency": "INR"},
           "timestamp": "2026-12-10T10:00:00Z"}


@pytest.fixture
def client(factory, settings, monkeypatch):
    async def override_session():
        async with factory() as s:
            yield s
    main_module.app.dependency_overrides[get_session] = override_session
    monkeypatch.setattr(main_module, "SessionFactory", factory)
    transport = ASGITransport(app=main_module.app)
    yield AsyncClient(transport=transport, base_url="http://test")
    main_module.app.dependency_overrides.clear()


@pytest.mark.asyncio
async def test_api_flow(client, factory, settings):
    async with client as c:
        r = await c.post("/api/v1/events", json=PAYMENT)
        assert r.status_code == 201 and r.headers.get("x-correlation-id")
        r = await c.post("/api/v1/events", json=PAYMENT)  # duplicate
        assert r.status_code == 200 and r.json()["duplicate"] is True
        r = await c.post("/api/v1/events", json={**PAYMENT, "event_id": "bad id!"})
        assert r.status_code == 422
        r = await c.get("/api/v1/events/evt_10001/result")
        assert r.status_code == 404  # not processed yet

        await process_event(factory, "evt_10001", settings=settings)

        r = await c.get("/api/v1/events/evt_10001")
        assert r.json()["status"] == "COMPLETED"
        r = await c.get("/api/v1/events/evt_10001/result")
        assert r.json()["result"]["amount"] == "1000"
        r = await c.get("/api/v1/events", params={"status": "COMPLETED"})
        assert r.json()["total"] == 1
        r = await c.post("/api/v1/events/evt_10001/retry")
        assert "no-op" in r.json()["detail"]
        r = await c.post("/api/v1/events/replay", json={"event_type": "PAYMENT_COMPLETED"})
        assert r.json()["skipped_completed"] == 1
        r = await c.get("/api/v1/metrics")
        assert r.json()["processed"] == 1
        assert (await c.get("/health")).json() == {"status": "ok"}
        assert (await c.get("/ready")).status_code == 200
        r = await c.get("/metrics")
        assert "events_processed_total" in r.text
        assert (await c.get("/api/v1/events/nope")).status_code == 404


@pytest.mark.asyncio
async def test_cors_allows_frontend_origin(client):
    async with client as c:
        # Preflight from the React dev server origin.
        r = await c.options(
            "/api/v1/events",
            headers={
                "Origin": "http://localhost:5173",
                "Access-Control-Request-Method": "POST",
                "Access-Control-Request-Headers": "content-type",
            },
        )
        assert r.headers.get("access-control-allow-origin") == "http://localhost:5173"
        # Simple request carries the header too; unknown origins do not.
        r = await c.get("/health", headers={"Origin": "http://localhost:5173"})
        assert r.headers.get("access-control-allow-origin") == "http://localhost:5173"
        r = await c.get("/health", headers={"Origin": "http://evil.example.com"})
        assert "access-control-allow-origin" not in r.headers


@pytest.mark.asyncio
async def test_ready_degraded_when_embedded_kafka_down(client, monkeypatch):
    from app.kafka_client import worker_status
    monkeypatch.setattr(main_module.settings, "embed_worker", True)
    monkeypatch.setitem(worker_status, "mode", "embedded")
    monkeypatch.setitem(worker_status, "relay", "retrying")
    monkeypatch.setitem(worker_status, "consumer", "retrying")
    async with client as c:
        r = await c.get("/ready")
        assert r.status_code == 503
        body = r.json()
        assert body["status"] == "degraded" and body["database"] == "ok"
        assert body["worker"]["relay"] == "retrying"
        # API itself still serves while Kafka is down.
        assert (await c.get("/health")).status_code == 200
        r = await c.post("/api/v1/events", json=PAYMENT)
        assert r.status_code == 201
        assert r.json()["status"] == "PENDING"
