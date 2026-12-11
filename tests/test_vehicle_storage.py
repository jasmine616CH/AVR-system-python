"""Dependency-free state/transaction tests, plus optional real Redis Lua tests."""

import asyncio
from copy import deepcopy
import hashlib
import importlib.util
import json
from pathlib import Path
import unittest
from unittest.mock import patch
from uuid import uuid4


_SPEC = importlib.util.spec_from_file_location(
    "vehicle_storage_under_test", Path(__file__).resolve().parents[1] / "server/module/vehicle/mapper/telemetry_mapper.py"
)
storage = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(storage)


def event(ts=1000, received=1100, *, vehicle="car-1", kind="telemetry", retained=False, **fields):
    payload = {"ts": ts, "online": True, **fields} if kind == "telemetry" else fields
    identity = str(uuid4())
    key = hashlib.sha256(
        f"{vehicle}/{kind}/{json.dumps(payload, sort_keys=True)}".encode()
    ).hexdigest() if kind == "telemetry" else identity
    return {
        "event_id": identity,
        "event_key": key,
        "vehicle_id": vehicle,
        "kind": kind,
        "payload": payload,
        "received_at_ms": received,
        "retained": retained,
    }


class MemoryTransaction:
    def __init__(self, database):
        self.db = database

    async def __aenter__(self):
        await self.db.lock.acquire()
        self.before = deepcopy((self.db.events, self.db.states, self.db.outbox))

    async def __aexit__(self, error_type, error, traceback):
        if error_type:
            self.db.events, self.db.states, self.db.outbox = self.before
        self.db.lock.release()


class MemoryConnection:
    def __init__(self):
        self.events = []
        self.states = {}
        self.outbox = {}
        self.event_sequence = self.revision_sequence = 0
        self.fail_outbox_insert = False
        self.lock = asyncio.Lock()
        self.last_history_args = None
        self.closed = False

    def transaction(self):
        return MemoryTransaction(self)

    async def fetchval(self, query, *args):
        query = " ".join(query.split())
        if query.startswith("INSERT INTO vehicle_events"):
            identity, key, vehicle, kind, payload, received, ts, retained = args
            if any(row["event_id"] == identity or row["event_key"] == key for row in self.events):
                return None
            self.event_sequence += 1
            self.events.append(dict(id=self.event_sequence, event_id=identity, event_key=key,
                                    vehicle_id=vehicle, kind=kind, payload=json.loads(payload),
                                    received_at_ms=received, telemetry_ts_ms=ts, retained=retained))
            return self.event_sequence
        if query.startswith("UPDATE vehicle_states"):
            vehicle, state = args
            self.revision_sequence += 1
            self.states[vehicle] = dict(vehicle_id=vehicle, revision=self.revision_sequence,
                                        state=json.loads(state))
            return self.revision_sequence
        if query == "SELECT 1":
            return 1
        raise AssertionError(f"Unexpected scalar query: {query}")

    async def execute(self, query, *args):
        query = " ".join(query.split())
        if query.startswith("INSERT INTO vehicle_states"):
            vehicle, state = args
            self.states.setdefault(vehicle, dict(vehicle_id=vehicle, revision=0, state=json.loads(state)))
        elif query.startswith("INSERT INTO vehicle_cache_outbox"):
            if self.fail_outbox_insert:
                raise RuntimeError("simulated outbox insertion failure")
            revision, vehicle, state = args
            self.outbox[revision] = dict(revision=revision, vehicle_id=vehicle, state=json.loads(state))
        elif query.startswith("DELETE FROM vehicle_cache_outbox"):
            self.outbox.pop(args[0])
        else:
            raise AssertionError(f"Unexpected statement: {query}")

    async def fetchrow(self, query, *args):
        assert "FOR UPDATE" in query
        return deepcopy(self.states[args[0]])

    async def fetch(self, query, *args):
        if "FROM vehicle_cache_outbox" in query:
            assert "FOR UPDATE SKIP LOCKED" in query
            return [deepcopy(self.outbox[key]) for key in sorted(self.outbox)[:args[0]]]
        if "FROM vehicle_states" in query:
            return [deepcopy(self.states[key]) for key in sorted(self.states)]
        if "FROM vehicle_events" in query:
            self.last_history_args = args
            vehicle, start, end, limit = args
            assert "ORDER BY id DESC" in query
            return [deepcopy(row) for row in reversed(self.events)
                    if row["vehicle_id"] == vehicle and row["kind"] == "telemetry"
                    and (start is None or row["telemetry_ts_ms"] >= start)
                    and (end is None or row["telemetry_ts_ms"] <= end)][:limit]
        raise AssertionError(f"Unexpected query: {query}")


class PoolLease:
    def __init__(self, connection):
        self.connection = connection

    async def __aenter__(self):
        return self.connection

    async def __aexit__(self, *args):
        pass


class MemoryPool:
    def __init__(self):
        self.connection = MemoryConnection()
        self.closed = False

    def acquire(self):
        return PoolLease(self.connection)

    async def close(self):
        self.closed = True


class MemoryRedis:
    """Model CAS semantics; optional fakeredis tests execute the actual Lua."""

    def __init__(self):
        self.values = {}
        self.available = True
        self.closed = False
        self.fail_after = None
        self.applies = 0

    async def ping(self):
        if not self.available:
            raise ConnectionError("simulated Redis outage")
        return True

    async def eval(self, script, key_count, key, vehicle, revision, envelope):
        await self.ping()
        if self.fail_after is not None and self.applies >= self.fail_after:
            raise ConnectionError("simulated mid-batch outage")
        assert key_count == 1 and key == storage.CACHE_KEY
        assert "HSET" in script and "EXPIRE" not in script
        current = self.values.get(vehicle)
        if current is None or json.loads(current)["revision"] < int(revision):
            self.values[vehicle] = envelope
            self.applies += 1
            return 1
        return 0

    async def hgetall(self, key):
        assert key == storage.CACHE_KEY
        await self.ping()
        return deepcopy(self.values)

    async def aclose(self):
        self.closed = True


class MergeTests(unittest.TestCase):
    def test_exact_empty_schema(self):
        state = storage._empty_state("car-1")
        self.assertEqual(set(state), {"vehicle_id", "telemetry", "received_at_ms", "last_position",
                                      "position_received_at_ms", "bridge_connected", "bridge_received_at_ms"})
        self.assertTrue(all(value is None for key, value in state.items() if key != "vehicle_id"))

    def test_position_survives_status_only_telemetry(self):
        state = storage._merge_state(None, event(position={"lat": 30.0, "lng": 104.0}))
        merged = storage._merge_state(state, event(2000, 2100, online=False))
        self.assertEqual(merged["last_position"], {"lat": 30.0, "lng": 104.0, "ts": 1000})
        self.assertEqual(merged["position_received_at_ms"], 1100)
        self.assertEqual(merged["telemetry"], {"ts": 2000, "online": False})

    def test_older_telemetry_does_not_replace_latest_or_position(self):
        state = storage._merge_state(None, event(2000, 2100, position={"lat": 20, "lng": 30}))
        self.assertEqual(storage._merge_state(state, event(1000, 5000, position={"lat": 1, "lng": 2})), state)

    def test_delayed_position_has_independent_clock(self):
        state = storage._merge_state(None, event(3000, 3100))
        result = storage._merge_state(state, event(2000, 3200, position={"lat": 1, "lng": 2}))
        self.assertEqual(result["telemetry"]["ts"], 3000)
        self.assertEqual(result["received_at_ms"], 3100)
        self.assertEqual(result["last_position"]["ts"], 2000)

    def test_equal_source_ts_older_arrival_cannot_regress(self):
        state = storage._merge_state(None, event(1000, 3000, speed=20))
        self.assertEqual(storage._merge_state(state, event(1000, 2000, speed=10)), state)

    def test_retained_connected_does_not_establish_liveness(self):
        state = storage._merge_state(None, event(kind="status", retained=True, connected=True))
        self.assertIsNone(state["bridge_connected"])
        self.assertIsNone(state["bridge_received_at_ms"])

    def test_retained_connected_does_not_override_offline(self):
        state = storage._merge_state(None, event(kind="status", connected=False))
        self.assertEqual(storage._merge_state(state, event(received=2000, kind="status", retained=True,
                                                         connected=True)), state)

    def test_retained_disconnected_is_kept(self):
        state = storage._merge_state(None, event(kind="status", retained=True, connected=False))
        self.assertIs(state["bridge_connected"], False)
        self.assertEqual(state["bridge_received_at_ms"], 1100)

    def test_status_arrival_order_and_telemetry_are_independent(self):
        state = storage._merge_state(None, event(kind="status", received=4000, connected=False))
        state = storage._merge_state(state, event(kind="status", received=3000, connected=True))
        state = storage._merge_state(state, event(5000, 5100))
        self.assertIs(state["bridge_connected"], False)
        self.assertEqual(state["bridge_received_at_ms"], 4000)
        self.assertEqual(state["telemetry"]["ts"], 5000)

    def test_merge_copies_inputs(self):
        incoming = event(position={"lat": 1, "lng": 2})
        state = storage._merge_state(None, incoming)
        before = deepcopy(state)
        merged = storage._merge_state(state, event(2000, 2100))
        merged["last_position"]["lat"] = 9
        incoming["payload"]["position"]["lat"] = 8
        self.assertEqual(state, before)


class StoreTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.store = storage.Store("postgresql://unused", "redis://unused")
        self.store._pool = self.pool = MemoryPool()
        self.db = self.pool.connection
        self.store._redis = self.redis = MemoryRedis()

    async def test_persist_commits_history_snapshot_and_outbox(self):
        incoming = event(position={"lat": 1, "lng": 2})
        await self.store.persist(incoming)
        self.assertEqual(len(self.db.events), 1)
        row = self.db.states["car-1"]
        self.assertEqual(row["state"]["telemetry"], incoming["payload"])
        self.assertEqual(self.db.outbox[row["revision"]]["state"], row["state"])
        self.assertEqual(self.redis.values, {})

    async def test_duplicate_content_does_not_refresh_freshness_or_outbox(self):
        await self.store.persist(event())
        await self.store.persist(event(received=9000))
        self.assertEqual(len(self.db.events), 1)
        self.assertEqual(len(self.db.outbox), 1)
        self.assertEqual(self.db.states["car-1"]["state"]["received_at_ms"], 1100)

    async def test_status_transitions_are_not_content_deduplicated(self):
        for value in (True, False, True):
            await self.store.persist(event(kind="status", connected=value))
        self.assertEqual(len(self.db.events), 3)
        self.assertIs(self.db.states["car-1"]["state"]["bridge_connected"], True)

    async def test_outbox_failure_rolls_back_history_and_snapshot(self):
        await self.store.persist(event())
        before = deepcopy((self.db.events, self.db.states, self.db.outbox))
        self.db.fail_outbox_insert = True
        with self.assertRaises(RuntimeError):
            await self.store.persist(event(2000, 2100))
        self.assertEqual((self.db.events, self.db.states, self.db.outbox), before)

    async def test_revision_is_allocated_independently_of_event_id(self):
        self.db.event_sequence = 100
        self.db.revision_sequence = 500
        await self.store.persist(event())
        self.assertEqual(self.db.events[0]["id"], 101)
        self.assertEqual(self.db.states["car-1"]["revision"], 501)

    async def test_concurrent_vehicle_events_keep_latest_and_all_history(self):
        await asyncio.gather(*(self.store.persist(event(ts, ts + 100))
                               for ts in (3000, 1000, 4000, 2000)))
        self.assertEqual(len(self.db.events), 4)
        self.assertEqual(self.db.states["car-1"]["state"]["telemetry"]["ts"], 4000)

    async def test_outbox_flush_applies_then_deletes_and_respects_limit(self):
        for ts in (1000, 2000, 3000):
            await self.store.persist(event(ts, ts + 100))
        self.assertEqual(await self.store.flush_outbox(2), 2)
        self.assertEqual(len(self.db.outbox), 1)
        self.assertEqual(json.loads(self.redis.values["car-1"])["state"]["telemetry"]["ts"], 2000)
        self.assertEqual(await self.store.flush_outbox(), 1)
        self.assertEqual(await self.store.flush_outbox(), 0)

    async def test_redis_outage_does_not_delete_outbox(self):
        await self.store.persist(event())
        self.redis.available = False
        self.assertEqual(await self.store.flush_outbox(), 0)
        self.assertEqual(len(self.db.outbox), 1)
        self.redis.available = True
        self.assertEqual(await self.store.flush_outbox(), 1)

    async def test_mid_batch_failure_only_removes_successful_rows(self):
        await self.store.persist(event())
        await self.store.persist(event(2000, 2100))
        self.redis.fail_after = 1
        self.assertEqual(await self.store.flush_outbox(), 1)
        self.assertEqual(list(self.db.outbox), [2])

    async def test_replay_after_redis_apply_before_sql_commit_is_safe(self):
        await self.store.persist(event())
        row = self.db.outbox[1]
        await self.store._apply_cache(row["vehicle_id"], row["revision"], row["state"])
        self.assertEqual(await self.store.flush_outbox(), 1)
        self.assertEqual(self.redis.applies, 1)
        self.assertEqual(self.db.outbox, {})

    async def test_older_snapshot_cannot_overwrite_cache(self):
        await self.store._apply_cache("car-1", 20, {"new": True})
        await self.store._apply_cache("car-1", 19, {"old": True})
        self.assertEqual(json.loads(self.redis.values["car-1"])["state"], {"new": True})

    async def test_startup_repair_rebuilds_snapshots_without_outbox(self):
        await self.store.persist(event())
        self.db.outbox.clear()
        await self.store._repair_cache()
        self.assertEqual(json.loads(self.redis.values["car-1"])["state"], self.db.states["car-1"]["state"])

    async def test_repair_outage_does_not_disable_pg_storage(self):
        await self.store.persist(event())
        self.redis.available = False
        await self.store._repair_cache()
        await self.store.persist(event(2000, 2100))
        self.assertEqual(len(self.db.events), 2)

    async def test_list_unwraps_and_repairs_missing_vehicle(self):
        await self.store.persist(event(vehicle="car-2"))
        await self.store.persist(event(vehicle="car-1"))
        states = await self.store.list_states()
        self.assertEqual([state["vehicle_id"] for state in states], ["car-1", "car-2"])
        self.assertNotIn("revision", states[0])
        self.assertEqual(len(self.redis.values), 2)

    async def test_list_repairs_stale_cache_and_falls_back_during_outage(self):
        await self.store.persist(event())
        await self.store.flush_outbox()
        await self.store.persist(event(2000, 2100))
        self.assertEqual((await self.store.list_states())[0]["telemetry"]["ts"], 2000)
        self.redis.available = False
        self.assertEqual((await self.store.list_states())[0]["telemetry"]["ts"], 2000)

    async def test_history_filters_source_time_and_vehicle_and_only_telemetry(self):
        await self.store.persist(event(1000, 9000))
        await self.store.persist(event(2000, 3000))
        await self.store.persist(event(3000, 4000))
        await self.store.persist(event(kind="status", connected=True))
        await self.store.persist(event(2000, 5000, vehicle="other"))
        rows = await self.store.history("car-1", 1000, 2000, 100)
        self.assertEqual([row["payload"]["ts"] for row in rows], [2000, 1000])
        self.assertEqual(set(rows[0]), {"id", "vehicle_id", "received_at_ms", "payload", "retained"})

    async def test_history_bounds_limits_and_empty_intervals(self):
        await self.store.history("car-1", None, None, 999999)
        self.assertEqual(self.db.last_history_args[-1], 1000)
        self.assertEqual(await self.store.history("car-1", 3000, 1000, 10), [])
        self.assertEqual(await self.store.history("car-1", None, None, 0), [])

    async def test_health_covers_independent_dependencies(self):
        self.assertEqual(await self.store.health(), {"postgres": True, "redis": True})
        self.redis.available = False
        self.assertEqual(await self.store.health(), {"postgres": True, "redis": False})
        self.store._pool = None
        self.assertEqual(await self.store.health(), {"postgres": False, "redis": False})

    async def test_close_releases_redis_and_postgres_clients(self):
        await self.store.close()
        self.assertTrue(self.redis.closed)
        self.assertTrue(self.pool.closed)
        await self.store.close()

    async def test_requires_open(self):
        store = storage.Store("unused", "unused")
        with self.assertRaises(RuntimeError):
            await store.persist(event())


try:
    from fakeredis.aioredis import FakeRedis
    import lupa  # noqa: F401 -- fakeredis needs Lua support to execute EVAL.
except ImportError:
    FakeRedis = None


@unittest.skipIf(FakeRedis is None, "optional fakeredis[lua] dependency is not installed")
class LuaTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.store = storage.Store("unused", "unused")
        self.redis = self.store._redis = FakeRedis(decode_responses=True)

    async def asyncTearDown(self):
        await self.redis.aclose()

    async def test_actual_lua_cas_large_ints_and_no_expiry(self):
        high = 2**53 + 2
        await self.store._apply_cache("car-1", high, {"current": True})
        await self.store._apply_cache("car-1", high - 1, {"older": True})
        await self.store._apply_cache("car-1", high, {"equal": True})
        state = json.loads(await self.redis.hget(storage.CACHE_KEY, "car-1"))
        self.assertEqual(state, {"revision": high, "state": {"current": True}})
        self.assertEqual(await self.redis.ttl(storage.CACHE_KEY), -1)

    async def test_actual_lua_decimal_length_transition_and_bad_cache_repair(self):
        await self.store._apply_cache("car-1", 9, {"n": 9})
        await self.store._apply_cache("car-1", 10, {"n": 10})
        await self.store._apply_cache("car-1", 9, {"n": -1})
        self.assertEqual(json.loads(await self.redis.hget(storage.CACHE_KEY, "car-1"))["revision"], 10)
        await self.redis.hset(storage.CACHE_KEY, "car-2", "broken JSON")
        await self.store._apply_cache("car-2", 1, {"fixed": True})
        self.assertEqual(json.loads(await self.redis.hget(storage.CACHE_KEY, "car-2"))["state"], {"fixed": True})


if __name__ == "__main__":
    unittest.main()
