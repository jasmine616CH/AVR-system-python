async def test_internal_route_rejects_missing_service_key(client):
    response = await client.get("/api/v1/health")

    assert response.status_code == 401
    assert response.json()["message"] == "Invalid service credentials"


async def test_internal_route_rejects_wrong_service_key(client):
    response = await client.get("/api/v1/health", headers={"X-Service-Key": "wrong"})

    assert response.status_code == 401


async def test_internal_route_accepts_configured_service_key(client):
    response = await client.get(
        "/api/v1/health",
        headers={"X-Service-Key": "test-service-secret"},
    )

    assert response.status_code == 200
    assert response.json()["data"] == {"status": "ok"}


async def test_internal_route_fails_closed_without_configured_key():
    from httpx import ASGITransport, AsyncClient

    from server.core.config import Settings
    from server.main import create_app

    async with AsyncClient(
        transport=ASGITransport(app=create_app(Settings(_env_file=None, app_env="test", internal_service_key=""))),
        base_url="http://test",
    ) as client:
        response = await client.get("/api/v1/health", headers={"X-Service-Key": "anything"})

    assert response.status_code == 503
    assert response.json()["message"] == "Internal service authentication is not configured"
