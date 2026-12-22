from fastapi import APIRouter

from server.module.vehicle.controller.telemetry_controller import router
from server.module.vehicle.controller.lap_route_controller import router as lap_route_router

api_router = APIRouter(prefix="/vehicle", tags=["vehicle"])
api_router.include_router(router)
api_router.include_router(lap_route_router)
