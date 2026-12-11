from contextlib import asynccontextmanager

from fastapi import FastAPI

from server.core.config import Settings, get_settings
from server.core.errors import install_error_handlers
from server.core.trace import install_trace_middleware
from server.router import api_router, public_router
from server.module.vehicle.mapper.telemetry_mapper import Store
from server.module.vehicle.service.mqtt_ingestor import Ingestor
from server.module.vehicle.service.telemetry_runtime import TelemetryRuntime


def create_app(settings: Settings | None = None, *, store_factory=Store, ingestor_factory=Ingestor) -> FastAPI:
    active_settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        runtime = None
        try:
            if active_settings.vehicle_mqtt_enabled:
                runtime = TelemetryRuntime(active_settings, store_factory, ingestor_factory)
                await runtime.start()
                app.state.vehicle_runtime = runtime
            yield
        finally:
            try:
                if runtime:
                    await runtime.close()
            finally:
                app.state.vehicle_runtime = None

    application = FastAPI(
        title=active_settings.app_name,
        version="0.1.0",
        description="Internal capability APIs called by the AVR Java business service.",
        lifespan=lifespan,
    )
    application.state.settings = active_settings
    application.state.vehicle_runtime = None
    install_trace_middleware(application)
    install_error_handlers(application)
    application.include_router(public_router)
    application.include_router(api_router, prefix=active_settings.api_v1_prefix)
    return application


app = create_app()
