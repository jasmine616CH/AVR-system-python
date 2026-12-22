import pytest
from httpx import ASGITransport, AsyncClient

from server.core.config import Settings
from server.main import create_app


@pytest.fixture
async def client() -> AsyncClient:
    settings = Settings(
        _env_file=None,
        app_env="test",
        internal_service_key="test-service-secret",
    )
    async with AsyncClient(transport=ASGITransport(app=create_app(settings)), base_url="http://test") as test_client:
        yield test_client
