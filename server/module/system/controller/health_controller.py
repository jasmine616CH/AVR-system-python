from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

from server.core.security import require_service_key
from server.module.system.service.health_service import HealthService
from server.schemas.common import success

public_router = APIRouter(tags=["health"])
api_router = APIRouter(tags=["health"], dependencies=[Depends(require_service_key)])


@public_router.get("/health/live")
async def live(request: Request):
    return success({"status": "alive"}, request.state.trace_id)


@public_router.get("/health/ready")
async def ready(request: Request):
    result = HealthService(request.app.state.settings).readiness()
    if request.app.state.settings.vehicle_mqtt_enabled:
        runtime = getattr(request.app.state, "vehicle_runtime", None)
        checks = await runtime.health() if runtime else {"mqtt": False, "postgres": False, "redis": False}
        result.checks.update({name: bool(checks[name]) for name in ("mqtt", "postgres", "redis")})
        result.status = "ready" if all(result.checks.values()) else "not_ready"
    response = success(result, request.state.trace_id)
    return JSONResponse(status_code=200 if result.status == "ready" else 503,
                        content=response.model_dump(mode="json"))


@api_router.get("/health", response_model_exclude_none=True)
async def health(request: Request, verbose: bool = False):
    data = HealthService(request.app.state.settings).integration_health(verbose).model_dump(exclude_none=True)
    return success(data, request.state.trace_id)
