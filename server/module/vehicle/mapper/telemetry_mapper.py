"""Use the commented vehicle status history as the only telemetry store.

Redis is a rebuildable cache. No raw-event, snapshot or outbox tables are used.
"""

from __future__ import annotations

from copy import deepcopy
import json
import logging
from typing import Any, Mapping

from server.module.vehicle.mapper.business_status_mapper import BusinessStatusMapper


logger = logging.getLogger(__name__)
CACHE_KEY = "vehicle:status:latest"
MAX_HISTORY_LIMIT = 1000
# 只校验现有共享表，不创建或修改数据库对象，也不依赖外部初始化 SQL 文件。
_SCHEMA_VALIDATION = """
SELECT d.vehicle_id, d.vehicle_sn, d.protocol, d.endpoint_config, v.vehicel_id
FROM vehicle.vehicle_device d
JOIN vehicle.vehicel v ON v.vehicel_id = d.vehicle_id LIMIT 0;
SELECT status_record_id, vehicle_id, online_status, run_status, location,
       speed_mps, battery_pct, recorded_at, mqtt_data
FROM vehicle.vehicle_status_history LIMIT 0;
"""
# Compare decimal strings rather than Lua doubles: PostgreSQL revisions are
# signed 64-bit integers and may eventually exceed exact IEEE-754 precision.
_CACHE_CAS = r'''
local current = redis.call('HGET', KEYS[1], ARGV[1])
if current then
    local revision = string.match(current, '^%s*{%s*"revision"%s*:%s*(%d+)')
    if revision and (#revision > #ARGV[2]
        or (#revision == #ARGV[2] and revision >= ARGV[2])) then
        return 0
    end
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
return 1
'''


def _encode(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def _decode(value: Any) -> dict[str, Any]:
    # asyncpg returns JSONB as text unless the caller installs a custom codec.
    if isinstance(value, (str, bytes, bytearray)):
        value = json.loads(value)
    if not isinstance(value, dict):
        raise ValueError("Expected a JSON object")
    return value


def _empty_state(vehicle_id: str) -> dict[str, Any]:
    return {
        "vehicle_id": vehicle_id,
        "telemetry": None,
        "received_at_ms": None,
        "last_position": None,
        "position_received_at_ms": None,
        "bridge_connected": None,
        "bridge_received_at_ms": None,
    }


def _is_newer(ts: int, received: int, old_ts: int | None, old_received: int | None) -> bool:
    return old_ts is None or (ts, received) >= (old_ts, old_received or 0)


def _merge_state(current: Mapping[str, Any] | None, event: Mapping[str, Any]) -> dict[str, Any]:
    """Merge independent telemetry, position, and bridge clocks without mutation.

    A heartbeat can be newer than the last GPS fix. Conversely, a delayed fix
    can improve the saved position without replacing a newer raw heartbeat.
    Retained ``connected=true`` records never establish or renew bridge liveness.
    """
    state = _empty_state(event["vehicle_id"])
    if current is not None:
        state.update({key: deepcopy(current[key]) for key in state if key in current})
    payload = event["payload"]
    received = event["received_at_ms"]
    if event["kind"] == "telemetry":
        timestamp = payload["ts"]
        old = state["telemetry"]
        if _is_newer(timestamp, received, old["ts"] if old else None, state["received_at_ms"]):
            state["telemetry"] = deepcopy(payload)
            state["received_at_ms"] = received
        position = payload.get("position")
        previous_position = state["last_position"]
        if position is not None and _is_newer(
            timestamp,
            received,
            previous_position["ts"] if previous_position else None,
            state["position_received_at_ms"],
        ):
            state["last_position"] = {**deepcopy(position), "ts": timestamp}
            state["position_received_at_ms"] = received
    elif event["kind"] == "status":
        if payload["connected"] and event["retained"]:
            return state
        old_received = state["bridge_received_at_ms"]
        if old_received is None or received >= old_received:
            state["bridge_connected"] = payload["connected"]
            state["bridge_received_at_ms"] = received
    else:
        raise ValueError("Event kind must be telemetry or status")
    return state


class Store:
    def __init__(self, database_url: str, redis_url: str,
                 business_write_enabled: bool = True, stale_s: float = 15.0) -> None:
        if not business_write_enabled:
            raise ValueError("Telemetry now requires the shared vehicle business schema")
        self.database_url = database_url
        self.redis_url = redis_url
        self._pool: Any = None
        self._redis: Any = None
        self.business_mapper = BusinessStatusMapper(stale_s)

    async def open(self) -> None:
        if self._pool is not None:
            return
        import asyncpg
        from redis.asyncio import Redis
        try:
            self._pool = await asyncpg.create_pool(
                self.database_url, min_size=1, max_size=5, timeout=10,
                command_timeout=30,
                server_settings={"search_path": "vehicle,public", "timezone": "UTC"},
            )
            async with self._pool.acquire() as connection:
                await connection.execute(_SCHEMA_VALIDATION)
            self._redis = Redis.from_url(self.redis_url, decode_responses=True,
                socket_connect_timeout=2, socket_timeout=2, retry_on_timeout=False)
            await self.refresh_cache()
        except BaseException:
            await self.close()
            raise

    async def close(self) -> None:
        redis, pool = self._redis, self._pool
        self._redis = self._pool = None
        try:
            if redis is not None:
                await redis.aclose()
        finally:
            if pool is not None:
                await pool.close()

    def _require_pool(self) -> Any:
        if self._pool is None:
            raise RuntimeError("Store.open() must be called before accessing PostgreSQL")
        return self._pool

    async def persist(self, event: dict) -> None:
        async with self._require_pool().acquire() as connection:
            async with connection.transaction():
                # Serialize each topic before reading its last state or checking
                # dedup, including when registry bindings change between reports.
                await connection.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended('avr.mqtt.' || $1::text,0))",
                    event["vehicle_id"],
                )
                vehicle_id = await self.business_mapper.binding(connection, event["vehicle_id"])
                duplicate = await connection.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM vehicle.vehicle_status_history "
                    "WHERE mqtt_data #>> '{event,event_key}' = $1)", event["event_key"],
                )
                if duplicate:
                    return
                row = await connection.fetchrow(
                    "SELECT mqtt_data->'state' AS state FROM vehicle.vehicle_status_history "
                    "WHERE mqtt_data #>> '{event,vehicle_id}' = $1 "
                    "ORDER BY status_record_id DESC,recorded_at DESC LIMIT 1", event["vehicle_id"],
                )
                old = _decode(row["state"]) if row else _empty_state(event["vehicle_id"])
                state = _merge_state(old, event)
                if event["kind"] == "telemetry":
                    business_status = (old["telemetry"], old["received_at_ms"]) != (state["telemetry"],state["received_at_ms"])
                else:
                    business_status = (event["payload"]["connected"] is False and
                        (old["bridge_connected"],old["bridge_received_at_ms"]) !=
                        (state["bridge_connected"],state["bridge_received_at_ms"]))
                revision = await self.business_mapper.write(
                    connection, vehicle_id, event, state, business_status)
        # Never fail a committed SQL transaction because of a disposable cache.
        try:
            await self._apply_cache(event["vehicle_id"], revision, state)
        except Exception:
            logger.warning("Redis update deferred; status history remains authoritative")

    async def _apply_cache(self, vehicle_id: str, revision: int, state: dict) -> None:
        if self._redis is None:
            raise RuntimeError("Redis client is not initialized")
        await self._redis.eval(_CACHE_CAS,1,CACHE_KEY,vehicle_id,str(revision),
                              _encode({"revision":revision,"state":state}))

    async def _snapshot_rows(self) -> list:
        async with self._require_pool().acquire() as connection:
            return await connection.fetch(
                "SELECT DISTINCT ON (mqtt_data #>> '{event,vehicle_id}') "
                "mqtt_data #>> '{event,vehicle_id}' AS vehicle_id, "
                "status_record_id AS revision,mqtt_data->'state' AS state "
                "FROM vehicle.vehicle_status_history WHERE mqtt_data ? 'state' "
                "ORDER BY mqtt_data #>> '{event,vehicle_id}',status_record_id DESC,recorded_at DESC"
            )

    async def refresh_cache(self) -> int:
        completed = 0
        for row in await self._snapshot_rows():
            try:
                await self._apply_cache(row["vehicle_id"],row["revision"],_decode(row["state"]))
                completed += 1
            except Exception:
                logger.warning("Redis refresh deferred; status history remains authoritative")
                break
        return completed

    async def list_states(self) -> list[dict]:
        rows = await self._snapshot_rows()
        states = [_decode(row["state"]) for row in rows]
        for row,state in zip(rows,states):
            try:
                await self._apply_cache(row["vehicle_id"],row["revision"],state)
            except Exception:
                break
        return states

    async def history(self, vehicle_id: str, start_ms: int | None,
                      end_ms: int | None, limit: int) -> list[dict]:
        limit = max(0,min(int(limit),MAX_HISTORY_LIMIT))
        if not limit or (start_ms is not None and end_ms is not None and start_ms>end_ms):
            return []
        async with self._require_pool().acquire() as connection:
            rows = await connection.fetch(
                "SELECT status_record_id AS id,mqtt_data->'event' AS event "
                "FROM vehicle.vehicle_status_history "
                "WHERE mqtt_data #>> '{event,vehicle_id}'=$1 "
                "AND mqtt_data #>> '{event,kind}'='telemetry' "
                "AND ($2::bigint IS NULL OR (mqtt_data #>> '{event,payload,ts}')::bigint >= $2) "
                "AND ($3::bigint IS NULL OR (mqtt_data #>> '{event,payload,ts}')::bigint <= $3) "
                "ORDER BY status_record_id DESC,recorded_at DESC LIMIT $4",
                vehicle_id,start_ms,end_ms,limit,
            )
        result = []
        for row in rows:
            event = _decode(row["event"])
            result.append({"id":row["id"],"vehicle_id":event["vehicle_id"],
                "received_at_ms":event["received_at_ms"],"payload":event["payload"],"retained":event["retained"]})
        return result

    async def health(self) -> dict:
        postgres_ok = redis_ok = False
        if self._pool is not None:
            try:
                async with self._pool.acquire() as connection:
                    postgres_ok = await connection.fetchval("SELECT 1 FROM vehicle.vehicle_status_history LIMIT 1") in (None,1)
            except Exception:
                pass
        if self._redis is not None:
            try:
                redis_ok = bool(await self._redis.ping())
            except Exception:
                pass
        return {"postgres":postgres_ok,"redis":redis_ok}
