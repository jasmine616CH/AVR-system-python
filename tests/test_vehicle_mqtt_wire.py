"""Check real Paho callbacks and manual ACKs against a loopback MQTT socket."""

import asyncio
from contextlib import asynccontextmanager
from copy import deepcopy
import json
import struct
import time

import pytest

from server.core.config import Settings
from server.module.vehicle.service.mqtt_ingestor import Ingestor


TIMEOUT = 3


def mqtt_string(value):
    encoded = value.encode()
    return struct.pack("!H", len(encoded)) + encoded


def packet(header, body):
    length = len(body)
    remaining = bytearray()
    while True:
        digit = length % 128
        length //= 128
        remaining.append(digit | (0x80 if length else 0))
        if not length:
            return bytes([header]) + bytes(remaining) + body


async def read_packet(reader):
    header = (await reader.readexactly(1))[0]
    length = 0
    for shift in range(0, 28, 7):
        digit = (await reader.readexactly(1))[0]
        length |= (digit & 0x7F) << shift
        if not digit & 0x80:
            assert length <= 65536, "Unexpectedly large test-client packet"
            return header, await reader.readexactly(length)
    raise AssertionError("Invalid MQTT remaining-length encoding")


def take_string(data, offset):
    length = struct.unpack_from("!H", data, offset)[0]
    start = offset + 2
    end = start + length
    assert end <= len(data)
    return data[start:end].decode(), end


class TinyBroker:
    """Only CONNECT, SUBSCRIBE, outgoing QoS1 PUBLISH, and incoming PUBACK."""

    def __init__(self):
        self.handshake = asyncio.Queue()
        self.incoming = asyncio.Queue()
        self.release_suback = asyncio.Event()
        self.suback_sent = asyncio.Event()
        self.tasks = []
        self.writers = []

    async def __aenter__(self):
        self.server = await asyncio.start_server(self.accept, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    def accept(self, reader, writer):
        self.writers.append(writer)
        self.tasks.append(asyncio.create_task(self.serve(reader, writer)))

    async def serve(self, reader, writer):
        try:
            connect = await asyncio.wait_for(read_packet(reader), TIMEOUT)
            await self.handshake.put(connect)
            assert connect[0] == 0x10, "Expected CONNECT"
            writer.write(packet(0x20, b"\x00\x00"))
            await writer.drain()
            subscribe = await asyncio.wait_for(read_packet(reader), TIMEOUT)
            await self.handshake.put(subscribe)
            assert subscribe[0] == 0x82, "Expected QoS1 SUBSCRIBE"
            await asyncio.wait_for(self.release_suback.wait(), TIMEOUT)
            writer.write(packet(0x90, subscribe[1][:2] + b"\x01\x01"))
            await writer.drain()
            self.suback_sent.set()
            while True:
                received = await asyncio.wait_for(read_packet(reader), TIMEOUT)
                await self.incoming.put(received)
                if received[0] == 0xE0:
                    assert received[1] == b""
                    return
        except asyncio.IncompleteReadError as error:
            if error.partial:
                raise

    async def publish(self, payload, mid, *, retained=False):
        await asyncio.wait_for(self.suback_sent.wait(), TIMEOUT)
        assert len(self.writers) == 1, "Unexpected reconnect to the test broker"
        body = mqtt_string("vehicles/wire-car/telemetry") + struct.pack("!H", mid) + payload
        self.writers[0].write(packet(0x32 | int(retained), body))
        await self.writers[0].drain()

    async def receive(self):
        return await asyncio.wait_for(self.incoming.get(), TIMEOUT)

    async def __aexit__(self, error_type, error, traceback):
        self.server.close()
        await self.server.wait_closed()
        for writer in self.writers:
            writer.close()
        try:
            await asyncio.wait_for(asyncio.gather(*(writer.wait_closed() for writer in self.writers)), TIMEOUT)
        finally:
            for task in self.tasks:
                if not task.done():
                    task.cancel()
            results = await asyncio.wait_for(asyncio.gather(*self.tasks, return_exceptions=True), TIMEOUT)
        if error_type is None:
            failures = [result for result in results if isinstance(result, Exception)]
            assert not failures, f"Test broker failed: {failures!r}"


class GatedStore:
    def __init__(self):
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.attempted = []
        self.persisted = []

    async def persist(self, event):
        self.attempted.append(deepcopy(event))
        self.entered.set()
        await self.release.wait()
        self.persisted.append(deepcopy(event))


async def wait_until(predicate):
    async def wait():
        while not predicate():
            await asyncio.sleep(0.005)

    await asyncio.wait_for(wait(), TIMEOUT)


@asynccontextmanager
async def connected_ingestor():
    async with TinyBroker() as broker:
        store = GatedStore()
        settings = Settings(_env_file=None, mqtt_host="127.0.0.1", mqtt_port=broker.port,
                            mqtt_client_id="wire-test-ingestor", queue_size=4)
        ingestor = Ingestor(settings, store)
        network_thread = None
        completed = False
        try:
            await asyncio.wait_for(ingestor.start(), TIMEOUT)
            network_thread = ingestor.client._thread
            assert network_thread is not None and network_thread.is_alive()
            header, body = await asyncio.wait_for(broker.handshake.get(), TIMEOUT)
            assert header == 0x10
            protocol, offset = take_string(body, 0)
            assert protocol == "MQTT"
            assert body[offset] == 4  # MQTT 3.1.1 protocol level.
            assert body[offset + 1] == 0  # Persistent session, no will or credentials.
            assert struct.unpack_from("!H", body, offset + 2)[0] == 30
            client_id, end = take_string(body, offset + 4)
            assert client_id == settings.mqtt_client_id
            assert end == len(body)

            header, body = await asyncio.wait_for(broker.handshake.get(), TIMEOUT)
            assert header == 0x82
            assert struct.unpack_from("!H", body)[0] > 0
            subscriptions = []
            offset = 2
            while offset < len(body):
                topic, offset = take_string(body, offset)
                subscriptions.append((topic, body[offset]))
                offset += 1
            assert subscriptions == [("vehicles/+/telemetry", 1), ("vehicles/+/status", 1)]
            assert ingestor.generation == 1
            assert ingestor.connected is False
            broker.release_suback.set()
            await wait_until(lambda: ingestor.connected)
            yield broker, ingestor, store
            completed = True
        finally:
            store.release.set()
            broker.release_suback.set()
            try:
                await asyncio.wait_for(ingestor.close(), TIMEOUT)
                if completed:
                    assert await broker.receive() == (0xE0, b"")
                    assert ingestor.connected is False
            finally:
                # Closing the socket also unblocks the Paho thread if shutdown fails.
                for writer in broker.writers:
                    writer.close()
                if network_thread is not None and network_thread.is_alive():
                    await asyncio.wait_for(asyncio.to_thread(network_thread.join, 1), TIMEOUT)
                assert network_thread is None or not network_thread.is_alive(), "Paho thread leaked"
                assert ingestor.task is None or ingestor.task.done(), "Ingest writer task leaked"


def telemetry():
    payload = {"ts": time.time_ns() // 1_000_000, "online": True, "speed": 1.25,
               "battery": 75, "mileage": 1234.5,
               "position": {"lat": 30.0, "lng": 104.0, "heading": 90.0}}
    return payload, json.dumps({"type": "telemetry", "payload": payload}).encode()


@pytest.mark.asyncio
async def test_real_paho_qos1_puback_waits_for_persistence_gate():
    async with connected_ingestor() as (broker, ingestor, store):
        expected, data = telemetry()
        before_ms = time.time_ns() // 1_000_000
        await broker.publish(data, 0x1234)
        await asyncio.wait_for(store.entered.wait(), TIMEOUT)
        assert len(store.attempted) == 1
        assert store.persisted == []
        assert ingestor.persisted == 0
        # Observe the actual socket while the store is blocked: Paho must not
        # automatically acknowledge delivery before the manual durability ACK.
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(broker.incoming.get(), 0.15)
        store.release.set()
        assert await broker.receive() == (0x40, b"\x12\x34")
        assert ingestor.persisted == 1
        assert len(store.persisted) == 1
        event = store.persisted[0]
        assert event == store.attempted[0]
        assert event["vehicle_id"] == "wire-car"
        assert event["kind"] == "telemetry"
        assert event["payload"] == expected
        assert event["retained"] is False
        assert before_ms <= event["received_at_ms"] <= time.time_ns() // 1_000_000
        assert event["event_id"]
        assert len(event["event_key"]) == 64
        assert ingestor.rejected == 0


@pytest.mark.asyncio
async def test_real_paho_rejects_retained_telemetry_and_acks_poison_message():
    async with connected_ingestor() as (broker, ingestor, store):
        _, data = telemetry()
        await broker.publish(data, 0x4321, retained=True)
        assert await broker.receive() == (0x40, b"\x43\x21")
        assert ingestor.rejected == 1
        assert ingestor.persisted == 0
        assert store.attempted == store.persisted == []
        assert not store.entered.is_set()
        assert ingestor.queue.empty()
        assert ingestor.queue.unfinished_tasks == 0
