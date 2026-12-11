from pydantic import BaseModel


class HealthVO(BaseModel):
    status: str
    service: str | None = None


class ReadinessVO(BaseModel):
    status: str
    checks: dict[str, bool]
