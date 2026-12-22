"""Opt-in real PostgreSQL/PostGIS checks in a newly created disposable database.

AVR_BUSINESS_TEST_DATABASE_URL must point to a test cluster with CREATEDB and
PostGIS available. Every test creates its own database and removes only that DB.
"""
import json
import os
import time
from pathlib import Path
from decimal import Decimal
from uuid import uuid4

import asyncpg
import pytest

from server.module.vehicle.mapper.telemetry_mapper import Store
from server.module.vehicle.mapper.business_status_mapper import VehicleBindingError
from server.module.vehicle.service.telemetry_protocol import parse_event


pytestmark = pytest.mark.skipif(not os.getenv("AVR_BUSINESS_TEST_DATABASE_URL"),
                                reason="Set AVR_BUSINESS_TEST_DATABASE_URL for disposable PostgreSQL/PostGIS tests")

BUSINESS_SCHEMA = """
CREATE EXTENSION postgis;
CREATE SCHEMA vehicle;
CREATE SCHEMA video;
CREATE TABLE video.video_channel (
    video_channel_id bigint PRIMARY KEY,
    vehicle_id integer NOT NULL,
    enabled smallint NOT NULL
);
CREATE TABLE vehicle.vehicel (vehicel_id integer PRIMARY KEY);
CREATE TABLE vehicle.vehicle_device (
    vehicle_device_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    vehicle_id integer REFERENCES vehicle.vehicel(vehicel_id),
    vehicle_sn varchar(64) NOT NULL UNIQUE,
    protocol varchar(25) NOT NULL,
    endpoint_config jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE TABLE vehicle.vehicle_command (command_id text PRIMARY KEY);
CREATE TABLE vehicle.vehicle_status_history (
    status_record_id bigint GENERATED ALWAYS AS IDENTITY,
    vehicle_id integer NOT NULL REFERENCES vehicle.vehicel(vehicel_id),
    online_status integer NOT NULL CHECK(online_status BETWEEN 0 AND 2),
    run_status integer NOT NULL CHECK(run_status BETWEEN 0 AND 4),
    location geography(Point,4326),
    speed_mps numeric(8,3) CHECK(speed_mps >= 0),
    battery_pct numeric(5,2) CHECK(battery_pct BETWEEN 0 AND 100),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (status_record_id, recorded_at)
) PARTITION BY RANGE (recorded_at);
CREATE TABLE vehicle.vehicle_status_history_default PARTITION OF vehicle.vehicle_status_history DEFAULT;
INSERT INTO vehicle.vehicel VALUES (7), (8);
INSERT INTO vehicle.vehicle_device (vehicle_id, vehicle_sn, protocol, endpoint_config)
VALUES (7, 'serial-7', 'MQTT', '{"mqtt_vehicle_id":"car-1"}');
"""


@pytest.fixture
async def real_store():
    admin = await asyncpg.connect(os.environ["AVR_BUSINESS_TEST_DATABASE_URL"])
    name = "avr_business_test_" + uuid4().hex
    await admin.execute(f'CREATE DATABASE "{name}"')
    store = None
    connection = None
    try:
        # Use the existing cluster connection settings but override only the DB.
        connection = await asyncpg.connect(os.environ["AVR_BUSINESS_TEST_DATABASE_URL"], database=name)
        await connection.execute(BUSINESS_SCHEMA)
        await connection.execute((Path(__file__).resolve().parents[1] / "server/module/vehicle/mapper/sql/003_consolidate_vehicle_history.sql").read_text(encoding="utf-8"))
        await connection.execute((Path(__file__).resolve().parents[1] / "server/module/vehicle/mapper/sql/005_vehicle_status_task_and_camera.sql").read_text(encoding="utf-8"))
        store = Store(os.environ["AVR_BUSINESS_TEST_DATABASE_URL"], "redis://127.0.0.1:1/0")
        # Store.open accepts a PostgreSQL DSN. Add an explicit database override
        # as a URI query parameter to keep credentials out of test output.
        from urllib.parse import urlsplit, urlunsplit
        parsed = urlsplit(os.environ["AVR_BUSINESS_TEST_DATABASE_URL"])
        store.database_url = urlunsplit(parsed._replace(path="/" + name))
        await store.open()
        yield store, connection
    finally:
        if store:
            await store.close()
        if connection:
            await connection.close()
        try:
            await admin.execute(f'DROP DATABASE "{name}"')
        finally:
            await admin.close()


def wire(vehicle="car-1", **fields):
    now = time.time_ns() // 1_000_000
    payload = {"ts": now, "online": True, **fields}
    return parse_event(f"vehicles/{vehicle}/telemetry", json.dumps({"type": "telemetry", "payload": payload}).encode(),
                       received_at_ms=now)


async def test_real_insert_units_geometry_java_query_and_dedup(real_store):
    store, db = real_store
    incoming = wire(speed=36, battery=87.126, position={"lat": 30.5, "lng": 104.2})
    await store.persist(incoming)
    await store.persist(incoming)
    rows = await db.fetch("""SELECT vehicle_id, online_status, run_status,
        ST_X(location::geometry) AS lng, ST_Y(location::geometry) AS lat,
        speed_mps, battery_pct, recorded_at FROM vehicle.vehicle_status_history
        WHERE vehicle_id=7 ORDER BY recorded_at DESC, status_record_id DESC""")
    assert len(rows) == 1
    assert dict(rows[0]) | {"recorded_at": None} == {
        "vehicle_id": 7, "online_status": 1, "run_status": 0, "lng": 104.2, "lat": 30.5,
        "speed_mps": Decimal("10.000"), "battery_pct": Decimal("87.13"), "recorded_at": None,
    }
    assert abs(rows[0]["recorded_at"].timestamp() - time.time()) < 5
    assert await db.fetchval("SELECT count(*) FROM vehicle.vehicle_status_history") == 1
    assert len(await store.list_states()) == 1


async def test_vehicle_status_records_task_placeholder_and_camera_at_insert(real_store):
    store, db = real_store
    await db.execute("INSERT INTO video.video_channel VALUES (1,8,1), (2,7,0), (9,7,1), (7,7,1)")
    await store.persist(wire(speed=36))
    await db.execute("UPDATE video.video_channel SET enabled=0 WHERE vehicle_id=7")
    await store.persist(wire(speed=18))

    rows = await db.fetch("""SELECT task_id, video_channel_id FROM vehicle.vehicle_status_history
                             ORDER BY status_record_id""")
    assert [tuple(row) for row in rows] == [(0, 7), (0, None)]


async def test_real_unbound_retry_binding_resolution_and_ambiguous_registry(real_store):
    store, db = real_store
    incoming = wire(vehicle="serial-8")
    with pytest.raises(VehicleBindingError):
        await store.persist(incoming)
    assert await db.fetchval("SELECT count(*) FROM vehicle.vehicle_status_history") == 0
    await db.execute("INSERT INTO vehicle.vehicle_device(vehicle_id,vehicle_sn,protocol) VALUES (8,'serial-8','mqtt')")
    await store.persist(incoming)
    assert await db.fetchval("SELECT vehicle_id FROM vehicle.vehicle_status_history") == 8
    await db.execute("""INSERT INTO vehicle.vehicle_device(vehicle_id,vehicle_sn,protocol,endpoint_config)
        VALUES (8,'collision','MQTT','{"mqtt_vehicle_id":"car-1"}')""")
    with pytest.raises(VehicleBindingError):
        await store.persist(wire())
    assert await db.fetchval("SELECT count(*) FROM vehicle.vehicle_status_history") == 1


async def test_real_business_error_rolls_back_all_then_same_event_retries_once(real_store):
    store, db = real_store
    await db.execute("""CREATE FUNCTION vehicle.reject_test_report() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'test business failure'; END $$;
        CREATE TRIGGER reject_test_report BEFORE INSERT ON vehicle.vehicle_status_history
        FOR EACH ROW EXECUTE FUNCTION vehicle.reject_test_report();""")
    incoming = wire()
    with pytest.raises(asyncpg.RaiseError, match="test business failure"):
        await store.persist(incoming)
    assert await db.fetchval("SELECT count(*) FROM vehicle.vehicle_status_history") == 0
    await db.execute("DROP TRIGGER reject_test_report ON vehicle.vehicle_status_history")
    await store.persist(incoming)
    assert await db.fetchval("SELECT count(*) FROM vehicle.vehicle_status_history") == 1


async def test_real_late_telemetry_stays_raw_without_overwriting_java_latest(real_store):
    store, db = real_store
    current = wire(speed=36)
    late = wire(ts=current["payload"]["ts"]-10000, speed=72)
    await store.persist(current)
    await store.persist(late)
    assert await db.fetchval("SELECT count(*) FROM vehicle.vehicle_status_history") == 2
    assert await db.fetchval("SELECT speed_mps FROM vehicle.vehicle_status_history WHERE mqtt_data->>'business_status' IS DISTINCT FROM 'false'") == Decimal("10.000")
    assert (await store.list_states())[0]["telemetry"]["speed"] == 36


async def test_real_explicit_null_id_never_falls_back_to_serial(real_store):
    store, db = real_store
    await db.execute("UPDATE vehicle.vehicle_device SET endpoint_config='{\"mqtt_vehicle_id\":null}'")
    with pytest.raises(VehicleBindingError):
        await store.persist(wire(vehicle="serial-7"))
    assert await db.fetchval("SELECT count(*) FROM vehicle.vehicle_status_history") == 0
