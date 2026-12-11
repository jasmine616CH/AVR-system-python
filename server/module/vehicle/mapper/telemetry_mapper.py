"""PostgreSQL history and snapshots with a replayable, revisioned Redis cache.

``persist`` commits only PostgreSQL work. Call ``flush_outbox`` regularly from
the service worker; Redis failures leave the durable outbox available to retry.
No cache key expires, so the last known position survives vehicle disconnects.
"""

from __future__ import annotations

from copy import deepcopy
import json
import logging
from pathlib import Path
from typing import Any, Mapping
from uuid import UUID


logger = logging.getLogger(__name__)
CACHE_KEY = "vehicle:latest"
MAX_HISTORY_LIMIT = 1000
MAX_OUTBOX_LIMIT = 1000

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
    """A single-process store; concurrent workers share PostgreSQL row locks."""

    def __init__(self, database_url: str, redis_url: str) -> None:
        self.database_url = database_url
        self.redis_url = redis_url
        self._pool: Any = None
        self._redis: Any = None

    async def open(self) -> None:
        if self._pool is not None:
            return
        # Deferred imports keep pure state tests usable without service extras.
        import asyncpg
        from redis.asyncio import Redis

        try:
            self._pool = await asyncpg.create_pool(
                self.database_url,
                min_size=1,
                max_size=5,
                timeout=10,
                command_timeout=30,
            )
            schema = (Path(__file__).resolve().parent / "sql" / "001_init.sql").read_text(
                encoding="utf-8"
            )
            async with self._pool.acquire() as connection:
                async with connection.transaction():
                    await connection.execute(
                        "SELECT pg_advisory_xact_lock(hashtext('vehicle_mqtt_server.schema.v1'))"
                    )
                    await connection.execute(schema)
            self._redis = Redis.from_url(
                self.redis_url,
                decode_responses=True,
                socket_connect_timeout=2,
                socket_timeout=2,
                retry_on_timeout=False,
            )
            await self._repair_cache()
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
        """Atomically deduplicate history, merge the snapshot, and enqueue Redis.

        Revisions are allocated *after* locking the vehicle, independently of
        event IDs, because concurrent insert order need not equal commit order.
        """
        payload = event["payload"]
        timestamp = payload["ts"] if event["kind"] == "telemetry" else None
        async with self._require_pool().acquire() as connection:
            async with connection.transaction():
                event_id = await connection.fetchval(
                    """INSERT INTO vehicle_events
                       (event_id, event_key, vehicle_id, kind, payload,
                        received_at_ms, telemetry_ts_ms, retained)
                       VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8)
                       ON CONFLICT DO NOTHING RETURNING id""",
                    UUID(event["event_id"]),
                    event["event_key"],
                    event["vehicle_id"],
                    event["kind"],
                    _encode(payload),
                    event["received_at_ms"],
                    timestamp,
                    event["retained"],
                )
                if event_id is None:
                    return
                vehicle_id = event["vehicle_id"]
                await connection.execute(
                    """INSERT INTO vehicle_states (vehicle_id, state)
                       VALUES ($1, $2::jsonb) ON CONFLICT (vehicle_id) DO NOTHING""",
                    vehicle_id,
                    _encode(_empty_state(vehicle_id)),
                )
                row = await connection.fetchrow(
                    "SELECT state FROM vehicle_states WHERE vehicle_id = $1 FOR UPDATE",
                    vehicle_id,
                )
                state = _encode(_merge_state(_decode(row["state"]), event))
                revision = await connection.fetchval(
                    """UPDATE vehicle_states
                       SET state = $2::jsonb, revision = nextval('vehicle_state_revision_seq')
                       WHERE vehicle_id = $1 RETURNING revision""",
                    vehicle_id,
                    state,
                )
                await connection.execute(
                    """INSERT INTO vehicle_cache_outbox (revision, vehicle_id, state)
                       VALUES ($1, $2, $3::jsonb)""",
                    revision,
                    vehicle_id,
                    state,
                )

    async def _apply_cache(self, vehicle_id: str, revision: int, state: dict) -> None:
        if self._redis is None:
            raise RuntimeError("Redis client is not initialized")
        await self._redis.eval(
            _CACHE_CAS,
            1,
            CACHE_KEY,
            vehicle_id,
            str(revision),
            _encode({"revision": revision, "state": state}),
        )

    async def _snapshot_rows(self) -> list:
        async with self._require_pool().acquire() as connection:
            return await connection.fetch(
                "SELECT vehicle_id, revision, state FROM vehicle_states ORDER BY vehicle_id"
            )

    async def _repair_cache(self) -> None:
        rows = await self._snapshot_rows()
        try:
            if self._redis is None:
                return
            await self._redis.ping()
            for row in rows:
                await self._apply_cache(row["vehicle_id"], row["revision"], _decode(row["state"]))
        except Exception:
            # PostgreSQL remains writable and the durable outbox can recover.
            logger.warning("Redis snapshot repair deferred; PostgreSQL remains authoritative")

    async def flush_outbox(self, limit: int = 100) -> int:
        """Apply and remove up to ``limit`` snapshots; leave failures for retry.

        SKIP LOCKED allows multiple flushers. A Redis CAS prevents an older
        batch or startup repair from overwriting a newer committed snapshot.
        A crash after HSET but before SQL commit is harmless on replay.
        """
        limit = max(0, min(int(limit), MAX_OUTBOX_LIMIT))
        if not limit or self._redis is None:
            return 0
        completed = 0
        async with self._require_pool().acquire() as connection:
            async with connection.transaction():
                rows = await connection.fetch(
                    """SELECT revision, vehicle_id, state FROM vehicle_cache_outbox
                       ORDER BY revision LIMIT $1 FOR UPDATE SKIP LOCKED""",
                    limit,
                )
                for row in rows:
                    try:
                        await self._apply_cache(
                            row["vehicle_id"], row["revision"], _decode(row["state"])
                        )
                    except Exception:
                        logger.warning("Redis outbox flush deferred; pending snapshots retained")
                        break
                    await connection.execute(
                        "DELETE FROM vehicle_cache_outbox WHERE revision = $1", row["revision"]
                    )
                    completed += 1
        return completed

    async def list_states(self) -> list[dict]:
        """Unwrap cached snapshots, repairing missing/stale entries from SQL.

        Check PostgreSQL revisions on each list so a partial Redis restart or
        an outstanding outbox cannot hide vehicles or keep stale liveness.
        Cache failures fall back to the already committed SQL snapshots.
        """
        rows = await self._snapshot_rows()
        cached = {}
        if self._redis is not None:
            try:
                cached = await self._redis.hgetall(CACHE_KEY)
            except Exception:
                logger.warning("Redis state read failed; serving PostgreSQL snapshots")
        states = []
        cache_writable = self._redis is not None
        for row in rows:
            state = _decode(row["state"])
            envelope = None
            try:
                raw = cached.get(row["vehicle_id"])
                if raw is not None:
                    envelope = _decode(raw)
                    revision = envelope["revision"]
                    if type(revision) is not int or revision < 0:
                        envelope = None
                    elif revision >= row["revision"]:
                        candidate = _decode(envelope["state"])
                        if set(candidate) == set(state) and candidate["vehicle_id"] == row["vehicle_id"]:
                            states.append(candidate)
                            continue
            except (ValueError, TypeError, KeyError):
                envelope = None
            states.append(state)
            if cache_writable:
                try:
                    await self._apply_cache(row["vehicle_id"], row["revision"], state)
                except Exception:
                    cache_writable = False
        return states

    async def history(
        self, vehicle_id: str, start_ms: int | None, end_ms: int | None, limit: int
    ) -> list[dict]:
        """Return telemetry by descending event ID, filtering source GPS/time ts.

        Both timestamp bounds are inclusive; ``None`` leaves that side open.
        The hard limit bounds API memory even if callers bypass HTTP validation.
        """
        limit = max(0, min(int(limit), MAX_HISTORY_LIMIT))
        if not limit or (start_ms is not None and end_ms is not None and start_ms > end_ms):
            return []
        async with self._require_pool().acquire() as connection:
            rows = await connection.fetch(
                """SELECT id, vehicle_id, received_at_ms, payload, retained
                   FROM vehicle_events
                   WHERE vehicle_id = $1 AND kind = 'telemetry'
                     AND ($2::bigint IS NULL OR telemetry_ts_ms >= $2)
                     AND ($3::bigint IS NULL OR telemetry_ts_ms <= $3)
                   ORDER BY id DESC LIMIT $4""",
                vehicle_id,
                start_ms,
                end_ms,
                limit,
            )
        return [
            {
                "id": row["id"],
                "vehicle_id": row["vehicle_id"],
                "received_at_ms": row["received_at_ms"],
                "payload": _decode(row["payload"]),
                "retained": row["retained"],
            }
            for row in rows
        ]

    async def health(self) -> dict:
        postgres_ok = redis_ok = False
        if self._pool is not None:
            try:
                async with self._pool.acquire() as connection:
                    postgres_ok = await connection.fetchval("SELECT 1") == 1
            except Exception:
                pass
        if self._redis is not None:
            try:
                redis_ok = bool(await self._redis.ping())
            except Exception:
                pass
        return {"postgres": postgres_ok, "redis": redis_ok}
