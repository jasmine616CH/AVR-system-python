import csv
import json
from unittest.mock import patch

import pytest

from server.module.vehicle.service.telemetry_protocol import parse_event


def telemetry(ts=1000, task="task-A", lap=1, vehicle="car-1", position=True, **fields):
    payload = {"ts": ts, "online": True, **fields}
    if task is not None:
        payload.update(task_id=task, lap=lap)
    if position:
        payload["position"] = {"lat": 30.5, "lng": 104.2, "heading": 90.0}
    return parse_event(f"vehicles/{vehicle}/telemetry",
                       json.dumps({"type": "telemetry", "payload": payload}).encode(), received_at_ms=ts)


def rows(path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        return list(csv.DictReader(source))


def test_protocol_accepts_task_and_current_lap_alias_and_keeps_old_payload():
    assert telemetry(task=123)["payload"]["task_id"] == 123
    raw = {"type": "telemetry", "payload": {"ts": 1000, "online": True, "task_id": "t", "current_lap": 0}}
    assert parse_event("vehicles/car-1/telemetry", json.dumps(raw).encode(), received_at_ms=1000)["payload"]["lap"] == 0
    assert telemetry(task=None, position=False)["payload"] == {"ts": 1000, "online": True}


@pytest.mark.parametrize("updates", [
    {"task_id": "t"}, {"lap": 1}, {"task_id": True, "lap": 1},
    {"task_id": "../bad", "lap": 1}, {"task_id": "", "lap": 1},
    {"task_id": -1, "lap": 1}, {"task_id": "t", "lap": -1},
    {"task_id": "t", "lap": True}, {"task_id": "t", "lap": "1"},
])
def test_protocol_rejects_ambiguous_recording_identity(updates):
    data = json.dumps({"type": "telemetry", "payload": {"ts": 1000, "online": True, **updates}}).encode()
    with pytest.raises(ValueError):
        parse_event("vehicles/car-1/telemetry", data, received_at_ms=1000)


@pytest.fixture
def recorder(tmp_path):
    from server.module.vehicle.service.lap_route_recorder import LapRouteRecorder
    return LapRouteRecorder(tmp_path)


async def test_lap_change_seals_only_previous_lap_sorted_and_deduplicated(recorder, tmp_path):
    await recorder.record(telemetry(2000, speed=3.6, battery=80))
    await recorder.record(telemetry(1000, speed=0))
    await recorder.record(telemetry(1000, speed=0))
    assert list(tmp_path.glob("*.csv")) == []
    await recorder.record(telemetry(3000, lap=2))
    files = list(tmp_path.glob("*.csv"))
    assert len(files) == 1
    points = rows(files[0])
    assert [r["sample_ts_ms"] for r in points] == ["1000", "2000"]
    assert {r["lap"] for r in points} == {"1"}
    assert points[0]["speed_kmh"] == "0.0"
    assert points[0]["battery_pct"] == ""
    assert points[1]["longitude"] == "104.2"
    assert points[1]["latitude"] == "30.5"
    sessions = await recorder.list("car-1")
    assert {s["status"] for s in sessions} == {"completed", "recording"}
    assert sum(s["point_count"] for s in sessions) == 3


async def test_explicit_complete_final_lap_is_idempotent_and_no_stop_guessing(recorder, tmp_path):
    await recorder.record(telemetry())
    await recorder.record(telemetry(2000, position=False, online=False))
    assert list(tmp_path.glob("*.csv")) == []
    result = await recorder.complete("car-1", "task-A", 1)
    assert result["status"] == "completed"
    assert result["point_count"] == 1
    assert await recorder.complete("car-1", "task-A", 1) == result
    await recorder.record(telemetry(3000))
    assert len(rows(await recorder.download("car-1", result["recording_id"]))) == 1


async def test_restart_recovers_recording_and_sealed_laps_ignore_late_samples(recorder, tmp_path):
    from server.module.vehicle.service.lap_route_recorder import LapRouteRecorder
    await recorder.record(telemetry())
    other = LapRouteRecorder(tmp_path)
    await other.record(telemetry(2000))
    await other.record(telemetry(3000, lap=2))
    await other.record(telemetry(4000, lap=1))
    assert len(list(tmp_path.glob("*.csv"))) == 1
    assert len(rows(next(tmp_path.glob("*.csv")))) == 2
    assert len(await other.list("car-1")) == 2


async def test_vehicles_tasks_and_missing_coordinates_never_mix(recorder, tmp_path):
    await recorder.record(telemetry(task=None))
    assert await recorder.list("car-1") == []
    await recorder.record(telemetry(position=False))
    await recorder.record(telemetry(2000))
    await recorder.record(telemetry(2000, vehicle="car-2"))
    await recorder.record(telemetry(3000, task="task-B"))
    old = next(s for s in await recorder.list("car-1") if s["task_id"] == "task-A")
    assert old["status"] == "interrupted"
    assert list(tmp_path.glob("*.csv")) == []
    # A delayed task-switch message cannot interrupt the current task.
    await recorder.record(telemetry(2500, task="task-C"))
    assert len(await recorder.list("car-1")) == 2
    await recorder.complete("car-2", "task-A", 1)
    result = rows(next(tmp_path.glob("*.csv")))
    assert {r["vehicle_id"] for r in result} == {"car-2"}


async def test_export_failure_survives_restart_and_retry_without_duplicate_points(recorder, tmp_path):
    from server.module.vehicle.service.lap_route_recorder import LapRouteRecorder
    await recorder.record(telemetry())
    with patch("server.module.vehicle.service.lap_route_recorder.os.replace", side_effect=OSError("disk failure")):
        with pytest.raises(OSError):
            await recorder.complete("car-1", "task-A", 1)
    other = LapRouteRecorder(tmp_path)
    result = await other.complete("car-1", "task-A", 1)
    assert result["status"] == "completed"
    assert len(rows(await other.download("car-1", result["recording_id"]))) == 1


async def test_unknown_or_unfinished_recordings_do_not_download(recorder):
    from server.module.vehicle.service.lap_route_recorder import RouteNotFound, RouteConflict
    with pytest.raises(RouteNotFound):
        await recorder.complete("car-1", "task-A", 1)
    await recorder.record(telemetry(position=False))
    active = (await recorder.list("car-1"))[0]
    with pytest.raises(RouteConflict):
        await recorder.download("car-1", active["recording_id"])
    with pytest.raises(RouteNotFound):
        await recorder.download("car-2", active["recording_id"])
    with pytest.raises(RouteConflict):
        await recorder.complete("car-1", "task-A", 1)


async def test_csv_formula_prefix_is_escaped_in_identifiers(recorder):
    await recorder.record(telemetry(task="-formula"))
    result = await recorder.complete("car-1", "-formula", 1)
    assert rows(await recorder.download("car-1", result["recording_id"]))[0]["task_id"] == "'-formula"


async def test_advance_export_failure_retries_both_laps_without_losing_boundary_point(recorder, tmp_path):
    await recorder.record(telemetry())
    boundary = telemetry(2000, lap=2)
    with patch("server.module.vehicle.service.lap_route_recorder.os.replace", side_effect=OSError("full disk")):
        await recorder.record(boundary)
        assert (await recorder.list("car-1"))[0]["point_count"] == 1
    await recorder.export_pending()
    await recorder.record(boundary)
    await recorder.complete("car-1", "task-A", 2)
    all_rows = [r for path in tmp_path.glob("*.csv") for r in rows(path)]
    assert sorted((r["lap"], r["sample_ts_ms"]) for r in all_rows) == [("1", "1000"), ("2", "2000")]


async def test_concurrent_duplicate_delivery_creates_one_point(recorder):
    import asyncio
    incoming = telemetry()
    await asyncio.gather(*(recorder.record(incoming) for _ in range(5)))
    result = await recorder.complete("car-1", "task-A", 1)
    assert result["point_count"] == 1


async def test_zero_lap_and_numeric_task_ids_are_supported(recorder):
    await recorder.record(telemetry(task=123, lap=0))
    result = await recorder.complete("car-1", 123, 0)
    assert result["task_id"] == "123"
    assert result["lap"] == 0


async def test_completed_task_cannot_open_unseen_lower_lap(recorder):
    await recorder.record(telemetry(lap=3))
    await recorder.complete("car-1", "task-A", 3)
    await recorder.record(telemetry(2000, lap=2))
    assert [(r["lap"], r["status"]) for r in await recorder.list("car-1")] == [(3, "completed")]


async def test_old_task_cannot_interrupt_new_task_after_task_switch(recorder):
    await recorder.record(telemetry())
    await recorder.record(telemetry(2000, task="task-B"))
    await recorder.record(telemetry(3000, task="task-A", lap=2))
    active = [r for r in await recorder.list("car-1") if r["status"] == "recording"]
    assert len(active) == 1
    assert active[0]["task_id"] == "task-B"


async def test_completed_old_task_cannot_interrupt_later_task(recorder):
    await recorder.record(telemetry())
    await recorder.complete("car-1", "task-A", 1)
    await recorder.record(telemetry(2000, task="task-B"))
    await recorder.record(telemetry(3000, task="task-A", lap=2))
    active = [r for r in await recorder.list("car-1") if r["status"] == "recording"]
    assert [(r["task_id"], r["lap"]) for r in active] == [("task-B", 1)]


async def test_broken_csv_does_not_block_other_vehicle_journal_or_exports(recorder):
    import os
    await recorder.record(telemetry())
    broken_id = (await recorder.list("car-1"))[0]["recording_id"]
    original = os.replace
    def replace(source, destination):
        if destination.name == broken_id + ".csv":
            raise PermissionError("file in use")
        return original(source, destination)
    with patch("server.module.vehicle.service.lap_route_recorder.os.replace", side_effect=replace):
        with pytest.raises(PermissionError):
            await recorder.complete("car-1", "task-A", 1)
        await recorder.record(telemetry(2000, vehicle="car-2"))
        good = await recorder.complete("car-2", "task-A", 1)
        assert good["point_count"] == 1
        assert (await recorder.list("car-1"))[0]["status"] == "sealing"
    await recorder.export_pending()
    assert (await recorder.list("car-1"))[0]["status"] == "completed"
