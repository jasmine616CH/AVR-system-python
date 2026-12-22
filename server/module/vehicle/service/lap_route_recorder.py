"""Durable per-task/per-lap route files, independent of the business schema.

SQLite is a local recovery journal, not a replacement for vehicle status history.
An active circle is never labelled complete because of silence or shutdown.
"""
import asyncio
import csv
import logging
import os
from pathlib import Path
import sqlite3
from uuid import uuid4

logger = logging.getLogger(__name__)


class RouteNotFound(Exception):
    pass


class RouteConflict(Exception):
    pass


class LapRouteRecorder:
    COLUMNS = ("vehicle_id", "task_id", "lap", "sample_ts_ms", "received_at_ms",
               "longitude", "latitude", "heading_deg", "speed_kmh", "mileage_km", "battery_pct")

    def __init__(self, directory: str | Path):
        self.directory = Path(directory).resolve()
        self._lock = asyncio.Lock()

    async def _run(self, operation, *args):
        async with self._lock:
            # Cancellation must not let a still-running writer race the next call.
            task = asyncio.create_task(asyncio.to_thread(self._dispatch, operation, args))
            try:
                return await asyncio.shield(task)
            except asyncio.CancelledError:
                await task
                raise

    def _dispatch(self, operation, args):
        self.directory.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.directory / "recordings.sqlite3", timeout=10)
        connection.row_factory = sqlite3.Row
        try:
            connection.execute("PRAGMA foreign_keys=ON")
            connection.execute("PRAGMA synchronous=FULL")
            connection.executescript("""
                CREATE TABLE IF NOT EXISTS recordings (
                    recording_id TEXT PRIMARY KEY, vehicle_id TEXT NOT NULL, task_id TEXT NOT NULL,
                    lap INTEGER NOT NULL, status TEXT NOT NULL,
                    started_ts_ms INTEGER NOT NULL, last_ts_ms INTEGER NOT NULL,
                    point_count INTEGER NOT NULL DEFAULT 0, completion_reason TEXT,
                    UNIQUE(vehicle_id, task_id, lap)
                );
                CREATE UNIQUE INDEX IF NOT EXISTS one_active_lap_per_vehicle
                    ON recordings(vehicle_id) WHERE status='recording';
                CREATE TABLE IF NOT EXISTS points (
                    recording_id TEXT NOT NULL REFERENCES recordings(recording_id),
                    event_key TEXT NOT NULL, sample_ts_ms INTEGER NOT NULL, received_at_ms INTEGER NOT NULL,
                    longitude REAL NOT NULL, latitude REAL NOT NULL, heading_deg REAL,
                    speed_kmh REAL, mileage_km REAL, battery_pct REAL,
                    PRIMARY KEY(recording_id,event_key)
                );
                CREATE INDEX IF NOT EXISTS ordered_route_points
                    ON points(recording_id,sample_ts_ms,received_at_ms,event_key);
            """)
            return operation(connection, *args)
        finally:
            connection.close()

    @staticmethod
    def _view(row):
        result = dict(row)
        result["csv_name"] = f"{row['recording_id']}.csv" if row["status"] == "completed" else None
        return result

    async def recover(self):
        await self._run(lambda connection: None)
        await self._try_exports()

    async def export_pending(self):
        await self._run(self._flush_exports)

    async def _try_exports(self):
        try:
            await self.export_pending()
        except OSError as error:
            # A locked destination must not block another vehicle's journal/DB.
            logger.warning('Route CSV export deferred (%s)', type(error).__name__)

    async def record(self, event: dict):
        if event["kind"] != "telemetry":
            return
        payload = event["payload"]
        if payload.get("task_id") is None or payload.get("lap") is None:
            return
        if await self._run(self._record, event):
            await self._try_exports()

    def _record(self, connection, event):
        p = event["payload"]
        vehicle, task, lap, ts = event["vehicle_id"], str(p["task_id"]), p["lap"], p["ts"]
        needs_export = False
        with connection:
            history = connection.execute(
                "SELECT MAX(lap),MAX(CASE WHEN completion_reason='task_changed' THEN 1 ELSE 0 END) "
                "FROM recordings WHERE vehicle_id=? AND task_id=?", (vehicle, task),
            ).fetchone()
            if history[0] is not None and (lap < history[0] or history[1]):
                return
            latest_session = connection.execute(
                "SELECT task_id,last_ts_ms FROM recordings WHERE vehicle_id=? "
                "ORDER BY last_ts_ms DESC,recording_id DESC LIMIT 1", (vehicle,),
            ).fetchone()
            # A previously completed task is also retired once another task
            # has started. It need not have had an active circle at the switch.
            if history[0] is not None and latest_session["task_id"] != task:
                return
            known = connection.execute(
                "SELECT * FROM recordings WHERE vehicle_id=? AND task_id=? AND lap=?",
                (vehicle, task, lap),
            ).fetchone()
            if known and known["status"] != "recording":
                return
            active = connection.execute(
                "SELECT * FROM recordings WHERE vehicle_id=? AND status='recording'", (vehicle,),
            ).fetchone()
            if active and (active["task_id"], active["lap"]) != (task, lap):
                if ts <= active["last_ts_ms"] or (active["task_id"] == task and lap < active["lap"]):
                    return
                if active["task_id"] == task:
                    state = "sealing" if active["point_count"] else "empty"
                    reason = "lap_advanced"
                    needs_export = state == "sealing"
                else:
                    state, reason = "interrupted", "task_changed"
                connection.execute(
                    "UPDATE recordings SET status=?,completion_reason=? WHERE recording_id=?",
                    (state, reason, active["recording_id"]),
                )
            if not known:
                if not active:
                    if latest_session is not None and ts <= latest_session["last_ts_ms"]:
                        return
                recording_id = uuid4().hex
                connection.execute(
                    "INSERT INTO recordings(recording_id,vehicle_id,task_id,lap,status,started_ts_ms,last_ts_ms) "
                    "VALUES (?,?,?,?,'recording',?,?)", (recording_id, vehicle, task, lap, ts, ts),
                )
            else:
                recording_id = known["recording_id"]
            connection.execute(
                "UPDATE recordings SET started_ts_ms=MIN(started_ts_ms,?),last_ts_ms=MAX(last_ts_ms,?) "
                "WHERE recording_id=?", (ts, ts, recording_id),
            )
            pos = p.get("position")
            if pos is not None and p["online"]:
                cursor = connection.execute(
                    "INSERT OR IGNORE INTO points VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (recording_id, event["event_key"], ts, event["received_at_ms"],
                     pos["lng"], pos["lat"], pos.get("heading"), p.get("speed"), p.get("mileage"), p.get("battery")),
                )
                if cursor.rowcount:
                    connection.execute(
                        "UPDATE recordings SET point_count=point_count+1 WHERE recording_id=?", (recording_id,),
                    )
        return needs_export

    @staticmethod
    def _safe_cell(value):
        # Identifiers are user/device input; prevent spreadsheet formula execution.
        return "'" + value if value and value[0] in "=+-@\t\r\n" else value

    def _flush_exports(self, connection, recording_id=None):
        query = "SELECT * FROM recordings WHERE status='sealing'"
        parameters = ()
        if recording_id is not None:
            query += " AND recording_id=?"
            parameters = (recording_id,)
        error = None
        for session in connection.execute(query, parameters).fetchall():
            try:
                self._export_one(connection, session)
            except OSError as failure:
                error = failure
        if error is not None:
            raise error

    def _export_one(self, connection, session):
        destination = self.directory / f"{session['recording_id']}.csv"
        temporary = destination.with_suffix(".csv.tmp")
        try:
            with temporary.open("w", encoding="utf-8-sig", newline="") as output:
                writer = csv.writer(output)
                writer.writerow(self.COLUMNS)
                prefix = (self._safe_cell(session["vehicle_id"]), self._safe_cell(session["task_id"]), session["lap"])
                for point in connection.execute(
                    "SELECT sample_ts_ms,received_at_ms,longitude,latitude,heading_deg,speed_kmh,mileage_km,battery_pct "
                    "FROM points WHERE recording_id=? ORDER BY sample_ts_ms,received_at_ms,event_key",
                    (session["recording_id"],),
                ):
                    writer.writerow((*prefix, *point))
                output.flush()
                os.fsync(output.fileno())
            os.replace(temporary, destination)
            with connection:
                connection.execute("UPDATE recordings SET status='completed' WHERE recording_id=?",
                                   (session["recording_id"],))
        finally:
            temporary.unlink(missing_ok=True)

    async def list(self, vehicle_id: str):
        return await self._run(lambda c: [self._view(row) for row in c.execute(
            "SELECT * FROM recordings WHERE vehicle_id=? ORDER BY last_ts_ms DESC,recording_id DESC LIMIT 100",
            (vehicle_id,),
        )])

    async def complete(self, vehicle_id: str, task_id: str | int, lap: int):
        def mark(connection):
            row = connection.execute("SELECT * FROM recordings WHERE vehicle_id=? AND task_id=? AND lap=?",
                                     (vehicle_id, str(task_id), lap)).fetchone()
            if row is None:
                raise RouteNotFound()
            if row["status"] == "completed":
                return row["recording_id"]
            if row["status"] not in ('recording', 'sealing') or not row["point_count"]:
                raise RouteConflict()
            with connection:
                connection.execute("UPDATE recordings SET status='sealing',completion_reason='explicit_complete' "
                                   "WHERE recording_id=?", (row["recording_id"],))
            return row["recording_id"]
        recording_id = await self._run(mark)
        await self._run(self._flush_exports, recording_id)
        return await self._run(lambda c: self._view(c.execute(
            "SELECT * FROM recordings WHERE recording_id=?", (recording_id,),
        ).fetchone()))

    async def download(self, vehicle_id: str, recording_id: str) -> Path:
        def locate(connection):
            row = connection.execute("SELECT * FROM recordings WHERE vehicle_id=? AND recording_id=?",
                                     (vehicle_id, recording_id)).fetchone()
            if row is None:
                raise RouteNotFound()
            if row["status"] != "completed":
                raise RouteConflict()
            path = self.directory / f"{row['recording_id']}.csv"
            if not path.is_file():
                raise FileNotFoundError("Completed route file is missing")
            return path
        return await self._run(locate)
