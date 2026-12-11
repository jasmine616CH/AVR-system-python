import pytest

from server.core.config import Settings


@pytest.mark.parametrize(
    ("service_key", "expected_status", "expected_auth"),
    [("", "not_ready", False), ("test-key", "ready", True)],
)
def test_readiness_can_be_evaluated_without_an_http_request(
    service_key, expected_status, expected_auth
):
    from server.module.system.service.health_service import HealthService

    service = HealthService(Settings(_env_file=None, internal_service_key=service_key))

    result = service.readiness()

    assert result.status == expected_status
    assert result.checks == {"internal_auth": expected_auth}


@pytest.mark.parametrize("verbose", [False, True])
def test_internal_health_only_includes_service_name_when_verbose(verbose):
    from server.module.system.service.health_service import HealthService

    service = HealthService(
        Settings(_env_file=None, app_name="Patrol Python", internal_service_key="test-key")
    )

    result = service.integration_health(verbose=verbose).model_dump(exclude_none=True)

    expected = {"status": "ok"}
    if verbose:
        expected["service"] = "Patrol Python"
    assert result == expected
