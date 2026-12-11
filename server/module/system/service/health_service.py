from server.core.config import Settings
from server.module.system.vo.health_vo import HealthVO, ReadinessVO


class HealthService:
    def __init__(self, settings: Settings):
        self.settings = settings

    def readiness(self) -> ReadinessVO:
        ready = bool(self.settings.internal_service_key)
        return ReadinessVO(status="ready" if ready else "not_ready", checks={"internal_auth": ready})

    def integration_health(self, verbose: bool = False) -> HealthVO:
        return HealthVO(status="ok", service=self.settings.app_name if verbose else None)
