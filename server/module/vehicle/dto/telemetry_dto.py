from pydantic import BaseModel, ConfigDict, Field


class Position(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True, allow_inf_nan=False)
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)
    heading: float | None = Field(default=None, ge=0, lt=360)


class Payload(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True, allow_inf_nan=False)
    ts: int = Field(gt=0, le=2**63 - 1)
    online: bool
    position: Position | None = None
    speed: float | None = Field(default=None, ge=0)
    mileage: float | None = Field(default=None, ge=0)
    battery: float | None = Field(default=None, ge=0, le=100)


class TelemetryMessage(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    type: str = Field(pattern=r'^telemetry$')
    payload: Payload


class BridgeStatus(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    connected: bool
