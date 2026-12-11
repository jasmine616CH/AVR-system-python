"""应用路由入口：统一注册业务模块，不编写业务逻辑。"""

from fastapi import APIRouter

from server.module.system.router import api_router as system_api_router
from server.module.system.router import public_router as system_public_router
from server.module.vehicle.router import api_router as vehicle_api_router

public_router = APIRouter()
public_router.include_router(system_public_router)

api_router = APIRouter()
api_router.include_router(system_api_router)
api_router.include_router(vehicle_api_router)
