from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query, Request, Response
from fastapi.responses import JSONResponse

from server.core.security import require_service_key
from server.module.vehicle.service.telemetry_service import TelemetryService, get_telemetry_service
from server.module.vehicle.vo.telemetry_vo import (
    FleetSnapshotVO, VehicleHealthVO, VehicleHistoryVO, VehicleSnapshotVO,
)
from server.schemas.common import ApiResponse, success


async def prevent_cache(response: Response):
    response.headers["Cache-Control"] = "no-store"


router = APIRouter(dependencies=[Depends(require_service_key), Depends(prevent_cache)])
Service = Annotated[TelemetryService, Depends(get_telemetry_service)]
VehicleId = Annotated[str, Path(pattern=r"^[A-Za-z0-9_-]{1,64}$")]


@router.get("/telemetry", response_model=ApiResponse[FleetSnapshotVO])
async def fleet(request: Request, service: Service):
    return success(await service.fleet(), request.state.trace_id)


@router.get("/telemetry/{vehicle_id}", response_model=ApiResponse[VehicleSnapshotVO])
async def vehicle(request: Request, vehicle_id: VehicleId, service: Service):
    return success(await service.vehicle(vehicle_id), request.state.trace_id)


@router.get("/telemetry/{vehicle_id}/history", response_model=ApiResponse[VehicleHistoryVO])
async def history(request: Request, vehicle_id: VehicleId, service: Service,
                  start_ms: int | None = Query(default=None, ge=0, le=2**63-1),
                  end_ms: int | None = Query(default=None, ge=0, le=2**63-1),
                  limit: int = Query(default=100, ge=1, le=1000)):
    return success(await service.history(vehicle_id, start_ms, end_ms, limit), request.state.trace_id)


@router.get("/health", response_model=ApiResponse[VehicleHealthVO])
async def health(request: Request, service: Service):
    checks = await service.runtime.health()
    ready = all(checks.get(name) for name in ("postgres", "redis", "mqtt"))
    result = success(VehicleHealthVO(ready=ready, checks=checks), request.state.trace_id)
    return JSONResponse(status_code=200 if ready else 503, content=result.model_dump(mode="json"),
                        headers={"Cache-Control": "no-store"})
