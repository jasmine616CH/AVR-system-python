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
