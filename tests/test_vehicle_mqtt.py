"""Exercise manual acknowledgements and overload without a network broker."""

import asyncio
from contextlib import asynccontextmanager
import json
import queue
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest

from server.core.config import Settings
from server.module.vehicle.service.mqtt_ingestor import Ingestor


NOW = 1_800_000_000_000
REAL_SLEEP = asyncio.sleep


def replace(settings, **updates):
    return settings.model_copy(update=updates)


def message(*, qos=1, mid=7, topic="vehicles/car-1/telemetry", retain=False, payload=None):
    if payload is None:
        payload = json.dumps({"type": "telemetry", "payload": {"ts": NOW, "online": True}}).encode()
    return SimpleNamespace(qos=qos, mid=mid, topic=topic, retain=retain, payload=payload)


@pytest.fixture
def ingestor():
    settings = Settings(_env_file=None, queue_size=1)
    store = SimpleNamespace(persist=AsyncMock())
    with patch("server.module.vehicle.service.mqtt_ingestor.mqtt.Client", autospec=True) as factory, patch("server.module.vehicle.service.mqtt_ingestor.time.time_ns", return_value=NOW * 1_000_000):
        instance = Ingestor(settings, store)
        yield instance, factory.return_value, store, factory


@asynccontextmanager
async def consuming(instance):
    task = asyncio.create_task(instance.consume())
    try:
        yield task
    finally:
        instance.stopping.set()
        task.cancel()
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), timeout=1)


async def wait_until_drained(instance):
    # A cancelled queue.join() worker keeps waiting forever after a regression.
    # Poll cooperatively so failed tests also terminate without live threads.
    async def drained():
        while instance.queue.unfinished_tasks:
            await REAL_SLEEP(0)

    await asyncio.wait_for(drained(), timeout=1)


async def test_circle_points_saved_after_db_commit_and_before_qos_ack(ingestor, tmp_path):
    from server.module.vehicle.service.lap_route_recorder import LapRouteRecorder
    from test_lap_routes import telemetry
    instance, client, store, _ = ingestor
    instance.route_recorder = LapRouteRecorder(tmp_path)
    incoming = telemetry(ts=NOW)
    instance.queue.put((incoming, 7, 1, instance.generation))
    async with consuming(instance):
        await wait_until_drained(instance)
    assert (await instance.route_recorder.list("car-1"))[0]["point_count"] == 1
    client.ack.assert_called_once_with(7, 1)
    assert store.persist.await_count == 1


async def test_failed_database_write_does_not_record_a_point(ingestor, tmp_path):
    from server.module.vehicle.service.lap_route_recorder import LapRouteRecorder
    from test_lap_routes import telemetry
    instance, client, store, _ = ingestor
    instance.route_recorder = LapRouteRecorder(tmp_path)
    store.persist.side_effect = RuntimeError("DB offline")
    instance.queue.put((telemetry(ts=NOW), 7, 1, instance.generation))
    async with consuming(instance):
        await asyncio.wait_for(_wait_for_attempt(store), 1)
    assert await instance.route_recorder.list("car-1") == []
    client.ack.assert_not_called()


async def _wait_for_attempt(store):
    while not store.persist.await_count:
        await REAL_SLEEP(.01)


async def test_csv_failure_retries_after_db_commit_and_withholds_ack(ingestor, tmp_path):
    from server.module.vehicle.service.lap_route_recorder import LapRouteRecorder
    from test_lap_routes import telemetry
    instance, client, store, _ = ingestor
    real_recorder = LapRouteRecorder(tmp_path)
    attempts = []
    async def record(event):
        attempts.append(event)
        if len(attempts) == 1:
            raise OSError("CSV storage not ready")
        await real_recorder.record(event)
    instance.route_recorder = SimpleNamespace(record=record)
    instance.queue.put((telemetry(ts=NOW), 7, 1, instance.generation))
    async def retry_sleep(delay):
        # Check the persistence boundary while disk recording is still failing.
        assert store.persist.await_count == 1
        client.ack.assert_not_called()
        await REAL_SLEEP(0)
    with patch("server.module.vehicle.service.mqtt_ingestor.asyncio.sleep", side_effect=retry_sleep):
        async with consuming(instance):
            await wait_until_drained(instance)
    assert len(attempts) == 2
    assert store.persist.await_count == 2
    assert (await real_recorder.list("car-1"))[0]["point_count"] == 1
    client.ack.assert_called_once_with(7, 1)


def test_client_uses_persistent_session_and_manual_ack(ingestor):
    instance, client, _, factory = ingestor
    assert factory.call_args.kwargs["manual_ack"] is True
    assert factory.call_args.kwargs["clean_session"] is False
    assert factory.call_args.kwargs["client_id"] == instance.settings.mqtt_client_id
    client.reconnect_delay_set.assert_called_once_with(min_delay=1, max_delay=30)
    client.max_inflight_messages_set.assert_called_once_with(20)
    assert client.on_message == instance.on_message


def test_connect_requires_successful_subscription_before_ready(ingestor):
    instance, client, _, _ = ingestor
    instance.on_connect(client, None, None, 0, None)
    assert instance.generation == 1
    assert instance.connected is False
    client.subscribe.assert_called_once_with([("vehicles/+/telemetry", 1), ("vehicles/+/status", 1)])
    instance.on_subscribe(client, None, 1, [SimpleNamespace(is_failure=False)] * 2, None)
    assert instance.connected is True
    instance.on_disconnect(client, None, None, 1, None)
    assert instance.connected is False
    instance.on_connect(client, None, None, 5, None)
    assert instance.generation == 1
    assert client.subscribe.call_count == 1


@pytest.mark.parametrize("codes", [[], [True], [False, True]])
def test_rejected_or_empty_suback_keeps_readiness_false(ingestor, codes):
    instance, client, _, _ = ingestor
    instance.connected = True
    instance.on_subscribe(client, None, 1, [SimpleNamespace(is_failure=value) for value in codes], None)
    assert instance.connected is False


@pytest.mark.asyncio
async def test_ack_waits_until_persistence_completes(ingestor):
    instance, client, store, _ = ingestor
    started, release = asyncio.Event(), asyncio.Event()

    async def persist(event):
        started.set()
        await release.wait()

    store.persist.side_effect = persist
    instance.on_message(client, None, message())
    client.ack.assert_not_called()
    async with consuming(instance):
        await asyncio.wait_for(started.wait(), timeout=1)
        client.ack.assert_not_called()
        assert instance.persisted == 0
        release.set()
        await wait_until_drained(instance)
        client.ack.assert_called_once_with(7, 1)
        assert instance.persisted == 1
        event = store.persist.call_args.args[0]
        assert event["vehicle_id"] == "car-1"
        assert event["received_at_ms"] == NOW


@pytest.mark.asyncio
async def test_failed_persistence_is_retried_before_ack_with_backoff(ingestor):
    instance, client, store, _ = ingestor
    attempts = []

    async def persist(event):
        client.ack.assert_not_called()
        attempts.append(event)
        if len(attempts) < 4:
            raise ConnectionError("database unavailable")

    store.persist.side_effect = persist
    instance.on_message(client, None, message())
    with patch("server.module.vehicle.service.mqtt_ingestor.asyncio.sleep", new_callable=AsyncMock) as sleep:
        async with consuming(instance):
            await wait_until_drained(instance)
    assert sleep.await_args_list == [call(1), call(2), call(4)]
    assert all(event is attempts[0] for event in attempts)
    assert instance.persisted == 1
    client.ack.assert_called_once_with(7, 1)


@pytest.mark.asyncio
async def test_cancelled_persistence_never_acknowledges(ingestor):
    instance, client, store, _ = ingestor
    started = asyncio.Event()

    async def persist(event):
        started.set()
        await asyncio.Event().wait()

    store.persist.side_effect = persist
    instance.on_message(client, None, message())
    async with consuming(instance):
        await asyncio.wait_for(started.wait(), timeout=1)
    client.ack.assert_not_called()
    assert instance.persisted == 0
    assert instance.queue.unfinished_tasks == 0


@pytest.mark.asyncio
async def test_redelivered_message_from_old_connection_is_not_acked_on_new_generation(ingestor):
    instance, client, store, _ = ingestor
    instance.on_message(client, None, message())
    instance.on_connect(client, None, None, 0, None)
    async with consuming(instance):
        await wait_until_drained(instance)
    store.persist.assert_awaited_once()
    assert instance.persisted == 1
    client.ack.assert_not_called()


@pytest.mark.asyncio
async def test_reconnection_while_persisting_does_not_ack_reused_packet_id(ingestor):
    instance, client, store, _ = ingestor
    started, release = asyncio.Event(), asyncio.Event()

    async def persist(event):
        started.set()
        await release.wait()

    store.persist.side_effect = persist
    instance.on_message(client, None, message())
    async with consuming(instance):
        await asyncio.wait_for(started.wait(), timeout=1)
        instance.on_disconnect(client, None, None, 1, None)
        instance.on_connect(client, None, None, 0, None)
        release.set()
        await wait_until_drained(instance)
    assert instance.persisted == 1
    client.ack.assert_not_called()


@pytest.mark.parametrize("bad", [
    {"payload": b"not JSON"}, {"payload": b'{"type":"telemetry","payload":{"ts":0,"online":true}}'},
    {"payload": b"x" * 16385}, {"topic": "vehicles/+/telemetry"}, {"retain": True},
])
@pytest.mark.parametrize("qos", [0, 1])
def test_bad_messages_are_rejected_without_persistence_and_poison_qos1_is_acked(ingestor, bad, qos):
    instance, client, store, _ = ingestor
    instance.on_message(client, None, message(qos=qos, **bad))
    assert instance.rejected == 1
    assert instance.queue.empty()
    store.persist.assert_not_called()
    assert instance.persisted == 0
    if qos:
        client.ack.assert_called_once_with(7, qos)
    else:
        client.ack.assert_not_called()


def test_qos0_queue_overflow_drops_new_sample_without_blocking_or_ack(ingestor):
    instance, client, store, _ = ingestor
    instance.on_message(client, None, message(qos=0, mid=1))
    instance.on_message(client, None, message(qos=0, mid=2))
    assert instance.queue.qsize() == 1
    assert instance.queue.get_nowait()[1:3] == (1, 0)
    instance.queue.task_done()
    assert instance.dropped_qos0 == 1
    assert instance.rejected == 0
    client.ack.assert_not_called()
    store.persist.assert_not_called()


@pytest.mark.asyncio
async def test_valid_qos0_is_persisted_without_ack(ingestor):
    instance, client, store, _ = ingestor
    instance.on_message(client, None, message(qos=0))
    async with consuming(instance):
        await wait_until_drained(instance)
    store.persist.assert_awaited_once()
    assert instance.persisted == 1
    client.ack.assert_not_called()


def test_qos1_full_queue_retries_without_dropping_or_early_ack(ingestor):
    instance, client, store, _ = ingestor
    instance.queue = MagicMock(spec=queue.Queue)
    instance.queue.put.side_effect = [queue.Full, None]
    instance.on_message(client, None, message())
    assert instance.queue.put.call_count == 2
    first, second = instance.queue.put.call_args_list
    assert first == second
    assert first.kwargs == {"timeout": 0.2}
    assert first.args[0][1:] == (7, 1, instance.generation)
    assert instance.dropped_qos0 == 0
    client.ack.assert_not_called()
    store.persist.assert_not_called()


@pytest.mark.asyncio
async def test_start_and_close_manage_writer_and_network_loop(ingestor):
    instance, client, _, _ = ingestor
    await instance.start()
    client.connect_async.assert_called_once_with(instance.settings.mqtt_host, instance.settings.mqtt_port, 30)
    client.loop_start.assert_called_once_with()
    await asyncio.wait_for(instance.close(), timeout=1)
    assert instance.stopping.is_set()
    assert instance.task.done()
    client.disconnect.assert_called_once_with()
    client.loop_stop.assert_called_once_with()


def test_tls_and_credentials_are_passed_to_client(ingestor):
    instance, _, _, factory = ingestor
    settings = replace(instance.settings, mqtt_username="ingest", mqtt_password="secret",
                       mqtt_tls=True, mqtt_ca_file="ca.pem", mqtt_cert_file="client.pem",
                       mqtt_key_file="client.key")
    Ingestor(settings, instance.store)
    client = factory.return_value
    client.username_pw_set.assert_called_once_with("ingest", "secret")
    client.tls_set.assert_called_once_with(ca_certs="ca.pem", certfile="client.pem", keyfile="client.key")


async def test_unbound_message_retries_without_ack_and_other_vehicle_continues(ingestor):
    from server.module.vehicle.mapper.business_status_mapper import VehicleBindingError
    instance,client,store,_=ingestor
    instance.settings=replace(instance.settings,queue_size=4)
    instance.queue=queue.Queue(maxsize=4)
    repaired=False
    async def persist(event):
        if event["vehicle_id"]=="car-1" and not repaired:
            raise VehicleBindingError("unbound")
    store.persist.side_effect=persist
    instance.on_message(client,None,message(mid=1))
    instance.on_message(client,None,message(mid=2,topic="vehicles/car-2/telemetry"))
    async with consuming(instance):
        await wait_until_drained(instance)
        client.ack.assert_called_once_with(2,1)
        assert len(instance.pending_bindings)==1
        repaired=True
        async def retried():
            while instance.persisted<2:
                await REAL_SLEEP(.01)
        await asyncio.wait_for(retried(),timeout=3)
        assert call(1,1) in client.ack.call_args_list
        assert not instance.pending_bindings


async def test_continuously_due_binding_retries_yield_to_registered_vehicles(ingestor):
    from server.module.vehicle.mapper.business_status_mapper import VehicleBindingError
    instance,client,store,_=ingestor
    instance.settings=replace(instance.settings,queue_size=4)
    instance.queue=queue.Queue(maxsize=4)
    clock=SimpleNamespace(now=0)
    attempts=[]
    for index in range(3):
        instance.pending_bindings.append((0,({"vehicle_id":f"pending-{index}"},index+10,1,instance.generation)))
    async def persist(event):
        attempts.append(event["vehicle_id"])
        if event["vehicle_id"].startswith("pending-"):
            clock.now+=2  # A whole retry rotation always exceeds the next deadline.
            if len(attempts)>=9:
                instance.stopping.set()
            await REAL_SLEEP(0)
            raise VehicleBindingError("still unbound")
        instance.stopping.set()
    store.persist.side_effect=persist
    instance.on_message(client,None,message(mid=2,topic="vehicles/car-2/telemetry"))
    fake_time=SimpleNamespace(monotonic=lambda:clock.now)
    with patch("server.module.vehicle.service.mqtt_ingestor.time",fake_time):
        async with consuming(instance) as task:
            await asyncio.wait_for(task,timeout=1)
    assert "car-2" in attempts
    client.ack.assert_called_once_with(2,1)
