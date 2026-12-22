"""Own MQTT, storage and background task lifecycle in one application process."""
import asyncio
import logging

from server.core.config import Settings
from server.core.logging_config import operation_log
from server.core.result_code import ResultCode
from server.module.vehicle.mapper.telemetry_mapper import Store
from server.module.vehicle.service.mqtt_ingestor import Ingestor

logger = logging.getLogger(__name__)


class TelemetryRuntime:
    def __init__(self, settings: Settings, store_factory=Store, ingestor_factory=Ingestor):
        self.settings = settings
        self.store = store_factory(settings.database_url, settings.redis_url,
                                   settings.vehicle_business_write_enabled, settings.telemetry_stale_s)
        self.ingestor = None
        self.ingestor_factory = ingestor_factory
        self.cache_task = None

    async def start(self):
        await self.store.open()
        self.ingestor = self.ingestor_factory(self.settings, self.store)
        await self.ingestor.start()
        self.cache_task = asyncio.create_task(self._refresh_cache(), name="vehicle-cache-refresh")

    async def _refresh_cache(self):
        while True:
            try:
                await self.store.refresh_cache()
                await asyncio.sleep(1)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                operation_log(logger, ResultCode.CACHE_RETRY, f"exception={type(error).__name__}")
                await asyncio.sleep(1)

    async def health(self):
        checks = await self.store.health()
        checks.update(mqtt=bool(self.ingestor and self.ingestor.connected),
                      ingest_queue=self.ingestor.queue.qsize() if self.ingestor else 0,
                      rejected=self.ingestor.rejected if self.ingestor else 0,
                      dropped_qos0=self.ingestor.dropped_qos0 if self.ingestor else 0,
                      binding_pending=len(getattr(self.ingestor,"pending_bindings",())) if self.ingestor else 0)
        return checks

    async def close(self):
        tasks = [self.cache_task] if self.cache_task else []
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        try:
            if self.ingestor:
                await self.ingestor.close()
        finally:
            await self.store.close()
