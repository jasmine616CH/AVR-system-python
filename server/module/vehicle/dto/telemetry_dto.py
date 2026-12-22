from typing import Annotated

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, StringConstraints, model_validator

TaskId = Annotated[str, StringConstraints(pattern=r'^[A-Za-z0-9_-]{1,64}$')] | Annotated[int, Field(ge=0, le=2**63-1)]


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
    task_id: TaskId | None = None
    lap: int | None = Field(default=None, ge=0, le=2**31-1, validation_alias=AliasChoices('lap', 'current_lap'))

    @model_validator(mode='after')
    def require_recording_identity_pair(self):
        if (self.task_id is None) != (self.lap is None):
            raise ValueError('task_id and lap must be supplied together')
        return self


class CompleteLapRequest(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    task_id: TaskId
    lap: int = Field(ge=0, le=2**31-1)


class TelemetryMessage(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    type: str = Field(pattern=r'^telemetry$')
    payload: Payload


class BridgeStatus(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    connected: bool
