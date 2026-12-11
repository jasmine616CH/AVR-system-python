from fastapi import APIRouter

from server.module.vehicle.controller.telemetry_controller import router

api_router = APIRouter(prefix="/vehicle", tags=["vehicle"])
api_router.include_router(router)
