async def test_liveness_returns_common_envelope_and_trace_id(client):
    response = await client.get("/health/live", headers={"X-Trace-Id": "java-request-17"})

    assert response.status_code == 200
    assert response.headers["X-Trace-Id"] == "java-request-17"
    assert response.json() == {
        "code": 0,
        "message": "ok",
        "data": {"status": "alive"},
        "trace_id": "java-request-17",
    }


async def test_liveness_generates_trace_id_when_missing(client):
    response = await client.get("/health/live")

    assert response.status_code == 200
    assert response.headers["X-Trace-Id"] == response.json()["trace_id"]
    assert response.json()["trace_id"]


async def test_readiness_reports_missing_internal_key():
    from httpx import ASGITransport, AsyncClient

    from server.core.config import Settings
    from server.main import create_app

    async with AsyncClient(
        transport=ASGITransport(app=create_app(Settings(_env_file=None, app_env="test", internal_service_key=""))),
        base_url="http://test",
    ) as client:
        response = await client.get("/health/ready")

    assert response.status_code == 503
    assert response.json()["data"] == {"status": "not_ready", "checks": {"internal_auth": False}}


async def test_readiness_is_ready_when_internal_key_is_configured(client):
    response = await client.get("/health/ready")

    assert response.status_code == 200
    assert response.json()["data"] == {"status": "ready", "checks": {"internal_auth": True}}
