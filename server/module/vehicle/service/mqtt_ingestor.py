"""MQTT callback thread -> bounded queue -> durable PostgreSQL writes."""
import asyncio
import logging
import queue
import threading
import time

import paho.mqtt.client as mqtt

from server.module.vehicle.service.telemetry_protocol import parse_event

log = logging.getLogger(__name__)


class Ingestor:
    def __init__(self, settings, store):
        self.settings, self.store = settings, store
        self.queue = queue.Queue(maxsize=settings.queue_size)
        self.stopping = threading.Event()
        self.connected = False
        self.generation = 0
        self.rejected = 0
        self.dropped_qos0 = 0
        self.persisted = 0
        self.task = None
        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=settings.mqtt_client_id, protocol=mqtt.MQTTv311,
            clean_session=False, manual_ack=True)
        self.client.reconnect_delay_set(min_delay=1, max_delay=30)
        self.client.max_inflight_messages_set(20)
        if settings.mqtt_username:
            self.client.username_pw_set(settings.mqtt_username, settings.mqtt_password or None)
        if settings.mqtt_tls:
            self.client.tls_set(ca_certs=settings.mqtt_ca_file or None,
                                certfile=settings.mqtt_cert_file or None,
                                keyfile=settings.mqtt_key_file or None)
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_subscribe = self.on_subscribe
        self.client.on_message = self.on_message

    def on_connect(self, client, userdata, flags, reason_code, properties):
        self.connected = False
        if reason_code != 0:
            log.warning('MQTT connection rejected: %s', reason_code)
            return
        self.generation += 1
        client.subscribe([('vehicles/+/telemetry', 1), ('vehicles/+/status', 1)])

    def on_subscribe(self, client, userdata, mid, reason_codes, properties):
        self.connected = bool(reason_codes) and all(not code.is_failure for code in reason_codes)
        if not self.connected:
            log.error('MQTT subscription rejected; check broker ACL')

    def on_disconnect(self, client, userdata, flags, reason_code, properties):
        self.connected = False

    def on_message(self, client, userdata, message):
        try:
            event = parse_event(message.topic, message.payload, retained=message.retain,
                                received_at_ms=time.time_ns() // 1_000_000,
                                max_bytes=self.settings.max_payload_bytes)
        except ValueError:
            self.rejected += 1
            if self.rejected == 1 or self.rejected % 100 == 0:
                log.warning('Rejected malformed/retained MQTT messages, count=%s', self.rejected)
            if message.qos:
                client.ack(message.mid, message.qos)
            return
        item = (event, message.mid, message.qos, self.generation)
        if not message.qos:
            try:
                self.queue.put_nowait(item)
            except queue.Full:
                self.dropped_qos0 += 1
                if self.dropped_qos0 == 1 or self.dropped_qos0 % 100 == 0:
                    log.error('Ingest overload: QoS0 samples dropped=%s', self.dropped_qos0)
            return
        # Backpressure QoS1 instead of acknowledging data that is not durable.
        # A prolonged DB outage can disconnect MQTT; the persistent broker
        # session retains unacknowledged QoS1 messages for redelivery.
        while not self.stopping.is_set():
            try:
                self.queue.put(item, timeout=.2)
                return
            except queue.Full:
                continue

    async def start(self):
        self.task = asyncio.create_task(self.consume(), name='mqtt-postgres-writer')
        self.client.connect_async(self.settings.mqtt_host, self.settings.mqtt_port, 30)
        self.client.loop_start()

    async def consume(self):
        while not self.stopping.is_set():
            try:
                item = await asyncio.to_thread(self.queue.get, True, .2)
            except queue.Empty:
                continue
            event, mid, qos, generation = item
            delay = 1
            try:
                while not self.stopping.is_set():
                    try:
                        await self.store.persist(event)
                        self.persisted += 1
                        if qos and generation == self.generation:
                            self.client.ack(mid, qos)
                        break
                    except asyncio.CancelledError:
                        raise
                    except Exception as error:
                        # Do not log DSNs, tokens, passwords or raw telemetry.
                        log.error('PostgreSQL ingest retry (%s)', type(error).__name__)
                        await asyncio.sleep(delay)
                        delay = min(delay * 2, 30)
            finally:
                self.queue.task_done()

    async def close(self):
        self.stopping.set()
        self.client.disconnect()
        await asyncio.to_thread(self.client.loop_stop)
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
