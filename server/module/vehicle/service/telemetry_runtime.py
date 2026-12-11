"""Own MQTT, storage and background task lifecycle in one application process."""
import asyncio
import logging

from server.core.config import Settings
from server.module.vehicle.mapper.telemetry_mapper import Store
from server.module.vehicle.service.mqtt_ingestor import Ingestor

logger = logging.getLogger(__name__)


class TelemetryRuntime:
    def __init__(self, settings: Settings, store_factory=Store, ingestor_factory=Ingestor):
        self.settings = settings
        self.store = store_factory(settings.database_url, settings.redis_url)
        self.ingestor = None
        self.ingestor_factory = ingestor_factory
        self.cache_task = None

    async def start(self):
        await self.store.open()
        self.ingestor = self.ingestor_factory(self.settings, self.store)
        await self.ingestor.start()
        self.cache_task = asyncio.create_task(self._flush_cache(), name="vehicle-redis-outbox")

    async def _flush_cache(self):
        while True:
            try:
                count = await self.store.flush_outbox()
                await asyncio.sleep(.01 if count else .25)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                logger.warning("Vehicle cache retry (%s)", type(error).__name__)
                await asyncio.sleep(1)

    async def health(self):
        checks = await self.store.health()
        checks.update(mqtt=bool(self.ingestor and self.ingestor.connected),
                      ingest_queue=self.ingestor.queue.qsize() if self.ingestor else 0,
                      rejected=self.ingestor.rejected if self.ingestor else 0,
                      dropped_qos0=self.ingestor.dropped_qos0 if self.ingestor else 0)
        return checks

    async def close(self):
        if self.cache_task:
            self.cache_task.cancel()
            await asyncio.gather(self.cache_task, return_exceptions=True)
        try:
            if self.ingestor:
                await self.ingestor.close()
        finally:
            await self.store.close()
