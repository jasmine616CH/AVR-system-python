"""The commented vehicle history is the only persistent telemetry store."""
import json
import asyncio
import os
from pathlib import Path
import re
import xml.etree.ElementTree as ET

import pytest

from test_business_postgres import real_store, wire


pytestmark = pytest.mark.skipif(not os.getenv("AVR_BUSINESS_TEST_DATABASE_URL"),reason="Disposable PostgreSQL tests")


async def test_ingestion_uses_only_existing_vehicle_history(real_store):
    store, db = real_store
    await store.persist(wire(speed=36, mileage=12.3, position={"lat":30.5,"lng":104.2,"heading":90}))
    assert await db.fetchval("SELECT count(*) FROM vehicle.vehicle_status_history") == 1
    for table in ("vehicle_events", "vehicle_states", "vehicle_cache_outbox", "vehicle_business_outbox"):
        assert await db.fetchval("SELECT to_regclass($1)", "vehicle." + table) is None
    raw = await db.fetchval("SELECT mqtt_data FROM vehicle.vehicle_status_history")
    assert json.loads(raw)["event"]["payload"]["mileage"] == 12.3
    assert len(await store.list_states()) == 1
    assert len(await store.history("car-1", None, None, 10)) == 1


async def test_concurrent_duplicate_and_out_of_order_reports(real_store):
    store,db=real_store
    current=wire(speed=36)
    await asyncio.gather(*(store.persist(current) for _ in range(5)))
    late=wire(ts=current["payload"]["ts"]-10000,speed=72)
    await store.persist(late)
    assert await db.fetchval("SELECT count(*) FROM vehicle.vehicle_status_history")==2
    assert (await store.list_states())[0]["telemetry"]["speed"]==36
    assert len(await store.history("car-1",late["payload"]["ts"],late["payload"]["ts"],10))==1


async def test_redis_outage_restart_and_repair_use_history(real_store):
    store,db=real_store
    from test_vehicle_storage import MemoryRedis
    await store._redis.aclose()
    store._redis=MemoryRedis()
    store._redis.available=False
    incoming=wire(speed=8.2)
    await store.persist(incoming)
    assert len(await store.list_states())==1
    assert (await store.health())["postgres"] is True
    assert (await store.health())["redis"] is False
    await store.close()
    await store.open()
    await store._redis.aclose()
    store._redis=MemoryRedis()
    assert await store.refresh_cache()==1
    assert len(store._redis.values)==1
    await store.persist(incoming)
    assert await db.fetchval("SELECT count(*) FROM vehicle.vehicle_status_history")==1


def java_query(name):
    path=Path(__file__).resolve().parents[2]/"AVR-System/src/main/resources/mapper/vehicle/VehicleStatusMapper.xml"
    if not path.exists():
        pytest.skip("Sibling Java mapper is unavailable")
    root=ET.parse(path).getroot()
    node=root.find(f"select[@id='{name}']")
    for include in node.findall("include"):
        include.text=root.find("sql[@id='columns']").text
    query="".join(node.itertext())
    names=[]
    def parameter(match):
        key=match.group(1)
        if key not in names: names.append(key)
        return "$"+str(names.index(key)+1)
    return re.sub(r"#\{(\w+)\}",parameter,query),names


async def test_actual_java_queries_skip_late_and_bridge_only_rows(real_store):
    store,db=real_store
    from server.module.vehicle.service.telemetry_protocol import parse_event
    current=wire(speed=36,position={"lat":30.5,"lng":104.2})
    await store.persist(current)
    await store.persist(wire(ts=current["payload"]["ts"]-10000,speed=72,position={"lat":30,"lng":104}))
    await store.persist(parse_event("vehicles/car-1/status",b'{"connected":true}',received_at_ms=current["received_at_ms"]+1))
    query,names=java_query("latest")
    row=await db.fetchrow(query,7)
    assert float(row["speed_mps"])==10
    assert float(row["longitude"])==104.2
    query,names=java_query("trajectory")
    import datetime
    args={"vehicleId":7,"from":datetime.datetime(2000,1,1,tzinfo=datetime.timezone.utc),
          "to":datetime.datetime(2100,1,1,tzinfo=datetime.timezone.utc),"limit":100}
    rows=await db.fetch(query,*(args[key] for key in names))
    assert len(rows)==1
