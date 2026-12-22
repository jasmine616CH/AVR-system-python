"""Internal-only route recording controls used by the Java task lifecycle."""
import sqlite3
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Path, Request
from fastapi.responses import FileResponse

from server.core.security import require_service_key
from server.module.vehicle.controller.telemetry_controller import prevent_cache
from server.module.vehicle.dto.telemetry_dto import CompleteLapRequest
from server.module.vehicle.service.lap_route_recorder import LapRouteRecorder, RouteConflict, RouteNotFound
from server.module.vehicle.vo.lap_route_vo import LapRouteVO
from server.schemas.common import ApiResponse, success

router = APIRouter(prefix='/routes', dependencies=[Depends(require_service_key), Depends(prevent_cache)])
VehicleId = Annotated[str, Path(pattern=r'^[A-Za-z0-9_-]{1,64}$')]


def get_recorder(request: Request) -> LapRouteRecorder:
    runtime = getattr(request.app.state, 'vehicle_runtime', None)
    recorder = getattr(runtime, 'route_recorder', None)
    if recorder is None:
        raise HTTPException(503, 'Route CSV recording is disabled')
    return recorder


Recorder = Annotated[LapRouteRecorder, Depends(get_recorder)]


async def invoke(operation, *args):
    try:
        return await operation(*args)
    except RouteNotFound as error:
        raise HTTPException(404, 'Route recording not found') from error
    except RouteConflict as error:
        raise HTTPException(409, 'Route is unfinished, interrupted or has no coordinates') from error
    except (OSError, sqlite3.Error) as error:
        raise HTTPException(503, 'Route CSV storage unavailable') from error


@router.get('/{vehicle_id}', response_model=ApiResponse[list[LapRouteVO]])
async def recordings(request: Request, vehicle_id: VehicleId, recorder: Recorder):
    return success(await invoke(recorder.list, vehicle_id), request.state.trace_id)


@router.post('/{vehicle_id}/complete', response_model=ApiResponse[LapRouteVO])
async def complete(request: Request, vehicle_id: VehicleId, body: CompleteLapRequest, recorder: Recorder):
    return success(await invoke(recorder.complete, vehicle_id, body.task_id, body.lap), request.state.trace_id)


@router.get('/{vehicle_id}/{recording_id}/csv')
async def download(vehicle_id: VehicleId, recording_id: UUID, recorder: Recorder):
    path = await invoke(recorder.download, vehicle_id, recording_id.hex)
    return FileResponse(path, media_type='text/csv', filename=path.name, headers={'Cache-Control': 'no-store'})
