from pydantic import BaseModel

from server.module.vehicle.dto.telemetry_dto import Payload


class LastPositionVO(BaseModel):
    lat: float
    lng: float
    heading: float | None = None
    ts: int


class VehicleSnapshotVO(BaseModel):
    vehicle_id: str
    online: bool
    bridge_connected: bool | None
    stale: bool
    received_at_ms: int | None
    telemetry: Payload | None
    last_position: LastPositionVO | None
    position_stale: bool


class FleetSnapshotVO(BaseModel):
    type: str = "fleet_snapshot"
    ts: int
    vehicles: list[VehicleSnapshotVO]


class HistoryItemVO(BaseModel):
    id: int
    vehicle_id: str
    received_at_ms: int
    payload: Payload
    retained: bool


class VehicleHistoryVO(BaseModel):
    vehicle_id: str
    items: list[HistoryItemVO]


class VehicleHealthVO(BaseModel):
    ready: bool
    checks: dict[str, bool | int]
