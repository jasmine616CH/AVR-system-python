import csv
import io
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient

from server.core.config import Settings
from server.main import create_app
from server.module.vehicle.service.lap_route_recorder import LapRouteRecorder
from test_lap_routes import telemetry

AUTH = {"X-Service-Key": "test-key"}


@pytest.fixture
async def api(tmp_path):
    recorder = LapRouteRecorder(tmp_path)
    app = create_app(Settings(_env_file=None, internal_service_key="test-key"))
    app.state.vehicle_runtime = SimpleNamespace(route_recorder=recorder)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client, recorder


async def test_complete_and_download_csv_contains_only_requested_circle(api):
    client, recorder = api
    await recorder.record(telemetry())
    await recorder.record(telemetry(2000))
    response = await client.post("/api/v1/vehicle/routes/car-1/complete",
                                 json={"task_id": "task-A", "lap": 1}, headers=AUTH)
    assert response.status_code == 200
    result = response.json()["data"]
    assert result["point_count"] == 2
    assert result["status"] == "completed"
    assert "trace_id" in response.json()
    record_id = result["recording_id"]
    response = await client.get(f"/api/v1/vehicle/routes/car-1/{record_id}/csv", headers=AUTH)
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/csv")
    assert response.headers["Cache-Control"] == "no-store"
    assert "attachment" in response.headers["content-disposition"]
    assert len(list(csv.DictReader(io.StringIO(response.content.decode("utf-8-sig"))))) == 2
    assert (await client.get(f"/api/v1/vehicle/routes/car-2/{record_id}/csv", headers=AUTH)).status_code == 404
    listed = await client.get("/api/v1/vehicle/routes/car-1", headers=AUTH)
    assert listed.json()["data"][0]["recording_id"] == record_id


@pytest.mark.parametrize("method,path,body", [
    ("GET", "/routes/car-1", None),
    ("POST", "/routes/car-1/complete", {"task_id": "t", "lap": 1}),
    ("GET", "/routes/car-1/00000000-0000-0000-0000-000000000000/csv", None),
])
async def test_routes_require_service_key(api, method, path, body):
    client, recorder = api
    response = await client.request(method, "/api/v1/vehicle"+path, json=body)
    assert response.status_code == 401


async def test_errors_are_enveloped_and_do_not_guess_completion(api):
    client, recorder = api
    assert (await client.post("/api/v1/vehicle/routes/car-1/complete",
            json={"task_id": "task-A", "lap": 1}, headers=AUTH)).status_code == 404
    await recorder.record(telemetry(position=False))
    response = await client.post("/api/v1/vehicle/routes/car-1/complete",
                                  json={"task_id": "task-A", "lap": 1}, headers=AUTH)
    assert response.status_code == 409
    assert response.json()["code"] == 409
    assert (await client.get("/api/v1/vehicle/routes/bad.id", headers=AUTH)).status_code == 422
    assert (await client.post("/api/v1/vehicle/routes/car-1/complete",
            json={"task_id": "../../bad", "lap": 1}, headers=AUTH)).status_code == 422


async def test_recording_disabled_returns_503():
    app = create_app(Settings(_env_file=None, internal_service_key="test-key"))
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.get("/api/v1/vehicle/routes/car-1", headers=AUTH)).status_code == 503


async def test_disk_failure_is_safe_503_without_leaking_local_paths(api):
    client, recorder = api
    recorder.list = AsyncMock(side_effect=OSError("private/path/key.csv"))
    response = await client.get("/api/v1/vehicle/routes/car-1", headers=AUTH)
    assert response.status_code == 503
    assert "private/path" not in response.text
