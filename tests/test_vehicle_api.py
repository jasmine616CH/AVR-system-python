import queue
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient

from server.core.config import Settings
from server.main import create_app

AUTH = {"X-Service-Key": "test-service-secret", "X-Trace-Id": "java-vehicle-17"}


@pytest.fixture
async def vehicle_api():
    app = create_app(Settings(_env_file=None, internal_service_key="test-service-secret"))
    store = SimpleNamespace(
        list_states=AsyncMock(return_value=[{
            "vehicle_id": "car-1", "telemetry": {"ts": 1000, "online": True, "speed": 3.6},
            "received_at_ms": 1000, "last_position": None,
            "position_received_at_ms": None, "bridge_connected": None,
        }]),
        history=AsyncMock(return_value=[]),
        health=AsyncMock(return_value={"postgres": True, "redis": True}),
    )
    app.state.vehicle_runtime = SimpleNamespace(
        store=store, ingestor=SimpleNamespace(connected=True, queue=queue.Queue(), rejected=0, dropped_qos0=0)
    )
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client, store


async def test_java_receives_envelope_and_freshness_without_browser_endpoint(vehicle_api):
    client, _ = vehicle_api
    response = await client.get("/api/v1/vehicle/telemetry/car-1", headers=AUTH)
    assert response.status_code == 200
    body = response.json()
    assert body["code"] == 0
    assert body["trace_id"] == "java-vehicle-17"
    assert body["data"]["vehicle_id"] == "car-1"
    assert body["data"]["telemetry"]["speed"] == 3.6
    assert body["data"]["online"] is False
    assert body["data"]["stale"] is True
    assert response.headers["Cache-Control"] == "no-store"
    assert (await client.get("/")).status_code == 404
    assert (await client.get("/api/vehicles")).status_code == 404


@pytest.mark.parametrize("path", ["/telemetry", "/telemetry/car-1", "/telemetry/car-1/history", "/health"])
async def test_vehicle_routes_require_internal_credentials(vehicle_api, path):
    client, store = vehicle_api
    response = await client.get("/api/v1/vehicle" + path)
    assert response.status_code == 401
    assert store.list_states.await_count == 0
    assert store.history.await_count == 0


async def test_history_preserves_boundaries_and_rejects_bad_ranges(vehicle_api):
    client, store = vehicle_api
    result = await client.get("/api/v1/vehicle/telemetry/car-1/history?start_ms=0&end_ms=20&limit=10", headers=AUTH)
    assert result.status_code == 200
    assert result.json()["data"] == {"vehicle_id": "car-1", "items": []}
    assert store.history.call_args.args == ("car-1", 0, 20, 10)
    for query in ("start_ms=20&end_ms=10", "limit=1001", "start_ms=-1"):
        result = await client.get("/api/v1/vehicle/telemetry/car-1/history?" + query, headers=AUTH)
        assert result.status_code == 422
    assert store.history.await_count == 1


async def test_storage_failure_is_503_and_unknown_device_is_404(vehicle_api):
    client, store = vehicle_api
    assert (await client.get("/api/v1/vehicle/telemetry/unknown", headers=AUTH)).status_code == 404
    assert (await client.get("/api/v1/vehicle/telemetry/bad.id", headers=AUTH)).status_code == 422
    store.list_states.side_effect = RuntimeError("private database credentials")
    response = await client.get("/api/v1/vehicle/telemetry", headers=AUTH)
    assert response.status_code == 503
    assert "private" not in response.text


async def test_disabled_runtime_fails_closed(client):
    result = await client.get("/api/v1/vehicle/telemetry", headers=AUTH)
    assert result.status_code == 503
    assert result.json()["code"] == 503


async def test_enabled_runtime_opens_and_closes_resources(tmp_path):
    store = SimpleNamespace(open=AsyncMock(), close=AsyncMock(), refresh_cache=AsyncMock(return_value=0))
    ingestor = SimpleNamespace(start=AsyncMock(), close=AsyncMock())
    settings = Settings(_env_file=None, internal_service_key="key", vehicle_mqtt_enabled=True,
                        database_url="postgresql://unused", redis_url="redis://unused",
                        route_csv_directory=tmp_path)
    app = create_app(settings, store_factory=lambda *_: store, ingestor_factory=lambda *_: ingestor)
    async with app.router.lifespan_context(app):
        assert store.open.await_count == 1
        assert ingestor.start.await_count == 1
        assert app.state.vehicle_runtime.store is store
        runtime = app.state.vehicle_runtime
        assert runtime.cache_task is not None
        assert runtime.route_task is not None
        assert ingestor.route_recorder is runtime.route_recorder
    assert ingestor.close.await_count == 1
    assert store.close.await_count == 1
    assert app.state.vehicle_runtime is None
    assert runtime.cache_task.done()
    assert runtime.route_task.done()


def test_enabling_ingestion_requires_dependencies_and_internal_auth():
    from pydantic import ValidationError
    with pytest.raises(ValidationError):
        Settings(_env_file=None, vehicle_mqtt_enabled=True)


async def test_startup_failure_closes_partially_started_resources():
    store = SimpleNamespace(open=AsyncMock(), close=AsyncMock())
    ingestor = SimpleNamespace(start=AsyncMock(side_effect=RuntimeError("cannot start")), close=AsyncMock())
    settings = Settings(_env_file=None, internal_service_key="key", vehicle_mqtt_enabled=True,
                        database_url="postgresql://unused", redis_url="redis://unused")
    app = create_app(settings, store_factory=lambda *_: store, ingestor_factory=lambda *_: ingestor)
    with pytest.raises(RuntimeError, match="cannot start"):
        async with app.router.lifespan_context(app):
            pytest.fail("Startup failure must prevent application readiness")
    assert ingestor.close.await_count == 1
    assert store.close.await_count == 1
    assert app.state.vehicle_runtime is None


async def test_readiness_and_internal_health_reflect_mqtt_subscription():
    from server.module.vehicle.service.telemetry_runtime import TelemetryRuntime
    settings = Settings(_env_file=None, internal_service_key="test-service-secret", vehicle_mqtt_enabled=True,
                        database_url="postgresql://unused", redis_url="redis://unused")
    app = create_app(settings)
    store = SimpleNamespace(health=AsyncMock(return_value={"postgres": True, "redis": True}))
    runtime = TelemetryRuntime(settings, store_factory=lambda *_: store)
    runtime.ingestor = SimpleNamespace(connected=False, queue=queue.Queue(), rejected=4, dropped_qos0=2)
    app.state.vehicle_runtime = runtime
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/health/ready")
        assert response.status_code == 503
        assert response.json()["data"]["checks"]["mqtt"] is False
        response = await client.get("/api/v1/vehicle/health", headers=AUTH)
        assert response.status_code == 503
        assert response.json()["data"]["checks"]["rejected"] == 4
        runtime.ingestor.connected = True
        assert (await client.get("/health/ready")).status_code == 200
        assert (await client.get("/api/v1/vehicle/health", headers=AUTH)).status_code == 200
