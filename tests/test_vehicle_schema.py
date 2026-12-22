"""Real PostgreSQL checks for module placement and lossless legacy migration.

Uses the same opt-in connection as test_business_postgres, with CREATEDB and
CREATEROLE (or superuser) for the temporary restricted-login test. Every test
owns a uniquely named disposable database and never changes the business DB.
"""
import json
import os
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

import asyncpg
import pytest

from server.module.vehicle.mapper.telemetry_mapper import Store
from test_vehicle_storage import event
from test_business_postgres import BUSINESS_SCHEMA


pytestmark = pytest.mark.skipif(
    not os.getenv("AVR_BUSINESS_TEST_DATABASE_URL"),
    reason="Set AVR_BUSINESS_TEST_DATABASE_URL for disposable PostgreSQL tests",
)
SQL_DIR = Path(__file__).resolve().parents[1] / "server/module/vehicle/mapper/sql"
LEGACY_SQL = Path(__file__).resolve().parent / "fixtures/legacy_vehicle_public.sql"
OBJECTS = (
    "vehicle_events", "vehicle_states", "vehicle_cache_outbox",
    "vehicle_business_outbox", "vehicle_state_revision_seq",
)


@pytest.fixture
async def empty_database():
    admin_dsn = os.environ["AVR_BUSINESS_TEST_DATABASE_URL"]
    admin = await asyncpg.connect(admin_dsn)
    name = "avr_schema_test_" + uuid4().hex
    await admin.execute(f'CREATE DATABASE "{name}"')
    dsn = urlunsplit(urlsplit(admin_dsn)._replace(path="/" + name))
    db = await asyncpg.connect(dsn)
    try:
        yield dsn, db
    finally:
        await db.execute("ROLLBACK")
        await db.close()
        try:
            await admin.execute(f'DROP DATABASE "{name}"')
        finally:
            await admin.close()


async def test_cleanup_keeps_commented_tables_and_is_idempotent(empty_database):
    _, db = empty_database
    await db.execute(BUSINESS_SCHEMA)
    await db.execute(LEGACY_SQL.read_text(encoding="utf-8"))
    tables=("vehicel","vehicle_device","vehicle_command","vehicle_status_history")
    original={name:await db.fetchval("SELECT to_regclass($1)::oid","vehicle."+name) for name in tables}
    script=(SQL_DIR/"003_consolidate_vehicle_history.sql").read_text(encoding="utf-8")
    await db.execute(script)
    await db.execute(script)
    for name,oid in original.items():
        assert await db.fetchval("SELECT to_regclass($1)::oid","vehicle."+name)==oid
    for schema in ("public","vehicle"):
        for name in OBJECTS:
            assert await db.fetchval("SELECT to_regclass($1)",schema+"."+name) is None
    assert await db.fetchval("SELECT count(*) FROM vehicle.vehicel")==2
    assert await db.fetchval("SELECT col_description('vehicle.vehicle_status_history'::regclass,attnum) FROM pg_attribute WHERE attrelid='vehicle.vehicle_status_history'::regclass AND attname='mqtt_data'")
    assert await db.fetchval("SELECT extnamespace='public'::regnamespace FROM pg_extension WHERE extname='postgis'")


async def test_cleanup_refuses_nonempty_table_without_partial_change(empty_database):
    _,db=empty_database
    await db.execute(BUSINESS_SCHEMA)
    await db.execute(LEGACY_SQL.read_text(encoding="utf-8"))
    await db.execute("INSERT INTO public.vehicle_states VALUES ('unbound',1,'{}')")
    with pytest.raises(asyncpg.RaiseError,match="nonempty"):
        await db.execute((SQL_DIR/"003_consolidate_vehicle_history.sql").read_text(encoding="utf-8"))
    await db.execute("ROLLBACK")
    assert await db.fetchval("SELECT count(*) FROM public.vehicle_states")==1
    assert not await db.fetchval("SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='vehicle.vehicle_status_history'::regclass AND attname='mqtt_data')")


async def test_startup_requires_migration_and_never_creates_tables(empty_database):
    dsn,db=empty_database
    await db.execute(BUSINESS_SCHEMA)
    store=Store(dsn,"redis://127.0.0.1:1/0")
    with pytest.raises(asyncpg.UndefinedColumnError):
        await store.open()
    assert store._pool is None
    for name in OBJECTS:
        assert await db.fetchval("SELECT to_regclass($1)","vehicle."+name) is None


async def test_precreated_schema_runs_without_owner_or_create_privileges(empty_database):
    dsn,db=empty_database
    await db.execute(BUSINESS_SCHEMA)
    await db.execute((SQL_DIR/"003_consolidate_vehicle_history.sql").read_text(encoding="utf-8"))
    role="avr_schema_runtime_"+uuid4().hex
    password=uuid4().hex
    await db.execute(f"CREATE ROLE {role} LOGIN PASSWORD '{password}'")
    runtime=None
    try:
        await db.execute(f"""GRANT USAGE ON SCHEMA vehicle TO {role};
            GRANT SELECT ON ALL TABLES IN SCHEMA vehicle TO {role};
            GRANT UPDATE ON vehicle.vehicle_device TO {role};
            GRANT INSERT ON vehicle.vehicle_status_history TO {role};
            GRANT USAGE ON ALL SEQUENCES IN SCHEMA vehicle TO {role};""")
        assert not await db.fetchval("SELECT has_schema_privilege($1,'vehicle','CREATE')",role)
        parsed=urlsplit(dsn)
        runtime_dsn=urlunsplit(parsed._replace(netloc=role+":"+password+"@"+parsed.netloc.rsplit("@",1)[1]))
        runtime=Store(runtime_dsn,"redis://127.0.0.1:1/0")
        await runtime.open()
        from test_vehicle_storage import MemoryRedis
        await runtime._redis.aclose()
        runtime._redis=MemoryRedis()
        await runtime.persist(event())
        assert len(await runtime.history("car-1",None,None,10))==1
        assert len(await runtime.list_states())==1
        assert await runtime.refresh_cache()==1
        assert await runtime.health()=={"postgres":True,"redis":True}
    finally:
        if runtime: await runtime.close()
        await db.execute(f"""REVOKE ALL ON ALL TABLES IN SCHEMA vehicle FROM {role};
            REVOKE ALL ON ALL SEQUENCES IN SCHEMA vehicle FROM {role};
            REVOKE ALL ON SCHEMA vehicle FROM {role}; DROP ROLE {role};""")
