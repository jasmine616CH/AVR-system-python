import time

from fastapi import HTTPException, Request

from server.module.vehicle.service.telemetry_protocol import snapshot
from server.module.vehicle.vo.telemetry_vo import FleetSnapshotVO, VehicleHistoryVO, VehicleSnapshotVO


class TelemetryService:
    def __init__(self, runtime, stale_s: float):
        self.runtime = runtime
        self.stale_s = stale_s

    async def fleet(self) -> FleetSnapshotVO:
        try:
            states = await self.runtime.store.list_states()
        except Exception as error:
            raise HTTPException(503, "Snapshot storage unavailable") from error
        return FleetSnapshotVO.model_validate(snapshot(states, time.time_ns() // 1_000_000, self.stale_s))

    async def vehicle(self, vehicle_id: str) -> VehicleSnapshotVO:
        fleet = await self.fleet()
        for vehicle in fleet.vehicles:
            if vehicle.vehicle_id == vehicle_id:
                return vehicle
        raise HTTPException(404, "Vehicle telemetry not found")

    async def history(self, vehicle_id: str, start_ms: int | None, end_ms: int | None, limit: int):
        if start_ms is not None and end_ms is not None and start_ms > end_ms:
            raise HTTPException(422, "start_ms must not exceed end_ms")
        try:
            items = await self.runtime.store.history(vehicle_id, start_ms, end_ms, limit)
        except Exception as error:
            raise HTTPException(503, "History storage unavailable") from error
        return VehicleHistoryVO(vehicle_id=vehicle_id, items=items)


def get_telemetry_service(request: Request) -> TelemetryService:
    runtime = getattr(request.app.state, "vehicle_runtime", None)
    if runtime is None:
        raise HTTPException(503, "Vehicle MQTT capability is disabled")
    return TelemetryService(runtime, request.app.state.settings.telemetry_stale_s)
