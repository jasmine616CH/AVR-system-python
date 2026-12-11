"""Wire-schema and display-freshness tests without broker or storage services."""

from copy import deepcopy
import json

import pytest

from server.module.vehicle.service.telemetry_protocol import parse_event, snapshot


NOW = 1_800_000_000_000
TOPIC = "vehicles/car-1/telemetry"


def wire(**fields):
    return json.dumps({"type": "telemetry", "payload": {"ts": NOW, "online": True, **fields}}).encode()


def state(vehicle_id="car-1", **fields):
    return {"vehicle_id": vehicle_id, "telemetry": {"ts": NOW, "online": True},
            "received_at_ms": NOW, "bridge_connected": True, "last_position": None,
            "position_received_at_ms": None, **fields}


@pytest.mark.parametrize("fields", [
    {}, {"battery": 0, "speed": 0, "mileage": 0}, {"battery": 100},
    {"position": {"lat": -90, "lng": -180, "heading": 0}},
    {"position": {"lat": 90, "lng": 180, "heading": 359.999}},
    {"position": None, "speed": None, "mileage": None, "battery": None},
    {"ts": 1}, {"ts": NOW + 5000},
])
def test_telemetry_accepts_schema_boundaries(fields):
    event = parse_event(TOPIC, wire(**fields), received_at_ms=NOW)
    assert event["vehicle_id"] == "car-1"
    assert event["kind"] == "telemetry"
    assert event["received_at_ms"] == NOW
    assert event["retained"] is False
    assert event["payload"]["online"] is True
    assert all(value is not None for value in event["payload"].values())


@pytest.mark.parametrize("fields", [
    {"ts": 0}, {"ts": -1}, {"ts": 2**63}, {"ts": NOW + 5001},
    {"ts": str(NOW)}, {"ts": float(NOW)}, {"ts": True},
    {"online": 1}, {"online": "true"}, {"online": None},
    {"speed": -0.001}, {"mileage": -1}, {"battery": -0.001}, {"battery": 100.001},
    {"speed": "1.2"}, {"speed": True}, {"speed": float("inf")},
    {"mileage": float("nan")}, {"battery": float("-inf")},
    {"position": {"lat": -90.001, "lng": 0}},
    {"position": {"lat": 90.001, "lng": 0}},
    {"position": {"lat": 0, "lng": -180.001}},
    {"position": {"lat": 0, "lng": 180.001}},
    {"position": {"lat": 0, "lng": 0, "heading": -0.001}},
    {"position": {"lat": 0, "lng": 0, "heading": 360}},
    {"position": {"lat": "30", "lng": 104}},
    {"position": {"lat": float("nan"), "lng": 104}},
    {"position": {"lat": 0}},
    {"position": {"lat": 0, "lng": 0, "altitude": 5}},
    {"unexpected": 1},
])
def test_telemetry_rejects_invalid_types_and_out_of_bounds_fields(fields):
    with pytest.raises(ValueError):
        parse_event(TOPIC, wire(**fields), received_at_ms=NOW)


@pytest.mark.parametrize("data", [
    b"", b"{", b"\xff", b"null", b"[]", b"true", b"42",
    b'{"payload":{"ts":1,"online":true}}',
    b'{"type":"status","payload":{"ts":1,"online":true}}',
    b'{"type":"telemetry","payload":{"online":true}}',
    b'{"type":"telemetry","payload":{"ts":1}}',
    b'{"type":"telemetry","payload":{"ts":1,"online":true},"extra":1}',
    "not bytes", bytearray(b"{}"),
])
def test_rejects_bad_json_envelopes_and_nonbytes(data):
    with pytest.raises(ValueError):
        parse_event(TOPIC, data, received_at_ms=NOW)


@pytest.mark.parametrize("topic", [
    "vehicles//telemetry", "vehicles/" + "x" * 65 + "/telemetry",
    "vehicles/a.b/telemetry", "vehicles/a b/telemetry", "vehicles/+/telemetry",
    "vehicles/car-1/unknown", "vehicles/car-1/telemetry/extra", "vehicles/car-1/telemetry\n",
    "/vehicles/car-1/telemetry", "vehicles/car/1/telemetry", "vehicles/\u8f66/telemetry",
])
def test_rejects_invalid_topics(topic):
    with pytest.raises(ValueError):
        parse_event(topic, wire(), received_at_ms=NOW)


@pytest.mark.parametrize("vehicle", ["a", "A_0-9", "x" * 64])
def test_vehicle_id_valid_boundaries(vehicle):
    assert parse_event(f"vehicles/{vehicle}/telemetry", wire(), received_at_ms=NOW)["vehicle_id"] == vehicle


def test_payload_size_limit_is_inclusive():
    data = wire()
    assert parse_event(TOPIC, data, received_at_ms=NOW, max_bytes=len(data))
    with pytest.raises(ValueError):
        parse_event(TOPIC, data, received_at_ms=NOW, max_bytes=len(data) - 1)


def test_timestamp_signed_bigint_upper_bound_is_accepted_without_future_skew():
    largest = 2**63 - 1
    assert parse_event(TOPIC, wire(ts=largest), received_at_ms=largest)["payload"]["ts"] == largest


def test_retained_telemetry_is_rejected_even_with_current_timestamp():
    with pytest.raises(ValueError, match="retained telemetry"):
        parse_event(TOPIC, wire(), retained=True, received_at_ms=NOW)


@pytest.mark.parametrize("connected", [True, False])
@pytest.mark.parametrize("retained", [True, False])
def test_bridge_status_contract_and_retained_flag(connected, retained):
    event = parse_event("vehicles/car-1/status", json.dumps({"connected": connected}).encode(),
                        retained=retained, received_at_ms=NOW)
    assert event["kind"] == "status"
    assert event["payload"] == {"connected": connected}
    assert event["retained"] is retained


@pytest.mark.parametrize("payload", [{}, {"connected": 1}, {"connected": "false"},
                                      {"connected": True, "ts": NOW}])
def test_status_rejects_missing_coerced_or_extra_fields(payload):
    with pytest.raises(ValueError):
        parse_event("vehicles/car-1/status", json.dumps(payload).encode(), received_at_ms=NOW)


def test_event_keys_deduplicate_telemetry_content_but_not_status_transitions():
    first = parse_event(TOPIC, wire(speed=2, battery=50), received_at_ms=NOW)
    reordered = json.dumps({"payload": {"battery": 50, "speed": 2, "online": True, "ts": NOW},
                            "type": "telemetry"}).encode()
    second = parse_event(TOPIC, reordered, received_at_ms=NOW + 1000)
    assert first["event_key"] == second["event_key"]
    assert first["event_id"] != second["event_id"]
    other = parse_event("vehicles/car-2/telemetry", wire(speed=2, battery=50), received_at_ms=NOW)
    changed = parse_event(TOPIC, wire(speed=3, battery=50), received_at_ms=NOW)
    assert first["event_key"] != other["event_key"]
    assert first["event_key"] != changed["event_key"]
    statuses = [parse_event("vehicles/car-1/status", b'{"connected":true}', received_at_ms=NOW)
                for _ in range(2)]
    assert statuses[0]["event_key"] != statuses[1]["event_key"]


@pytest.mark.parametrize("source_age,arrival_age,fresh", [
    (0, 0, True), (15000, 15000, True), (15001, 0, False), (0, 15001, False),
    (-5000, 0, True), (-5001, 0, False), (0, -1, False), (60000, 0, False),
])
def test_freshness_requires_both_source_and_arrival_clocks(source_age, arrival_age, fresh):
    item = state(telemetry={"ts": NOW - source_age, "online": True}, received_at_ms=NOW - arrival_age)
    vehicle = snapshot([item], NOW)["vehicles"][0]
    assert vehicle["stale"] is not fresh
    assert vehicle["online"] is fresh
    assert vehicle["bridge_connected"] is (True if fresh else None)


@pytest.mark.parametrize("bridge,online,expected", [
    (True, True, True), (None, True, True), (False, True, False),
    (True, False, False), (None, False, False), (False, False, False),
])
def test_online_requires_fresh_online_telemetry_and_no_explicit_bridge_disconnect(bridge, online, expected):
    result = snapshot([state(bridge_connected=bridge, telemetry={"ts": NOW, "online": online})], NOW)
    assert result["vehicles"][0]["online"] is expected
    assert result["vehicles"][0]["stale"] is False


@pytest.mark.parametrize("fields", [{"telemetry": None}, {"received_at_ms": None}])
def test_missing_telemetry_or_arrival_is_offline(fields):
    vehicle = snapshot([state(**fields)], NOW)["vehicles"][0]
    assert vehicle["stale"] is True
    assert vehicle["online"] is False


@pytest.mark.parametrize("source_age,arrival_age,fresh", [
    (0, 0, True), (15000, 15000, True), (15001, 0, False), (0, 15001, False),
    (-5000, 0, True), (-5001, 0, False), (0, -1, False),
])
def test_last_position_has_independent_freshness_and_is_preserved(source_age, arrival_age, fresh):
    position = {"lat": 30.0, "lng": 104.0, "ts": NOW - source_age}
    item = state(last_position=position, position_received_at_ms=NOW - arrival_age)
    vehicle = snapshot([item], NOW)["vehicles"][0]
    assert vehicle["telemetry"].get("position") is None
    assert vehicle["last_position"] == position
    assert vehicle["position_stale"] is not fresh
    assert vehicle["online"] is True


def test_fresh_position_does_not_resurrect_stale_telemetry_or_bridge():
    item = state(telemetry={"ts": NOW - 60000, "online": True},
                 last_position={"lat": 30, "lng": 104, "ts": NOW}, position_received_at_ms=NOW)
    vehicle = snapshot([item], NOW)["vehicles"][0]
    assert vehicle["position_stale"] is False
    assert vehicle["online"] is False
    assert vehicle["bridge_connected"] is None


def test_last_position_without_arrival_time_is_kept_but_stale():
    position = {"lat": 30, "lng": 104, "ts": NOW}
    result = snapshot([state(last_position=position)], NOW)["vehicles"][0]
    assert result["last_position"] == position
    assert result["position_stale"] is True
    assert result["online"] is True


def test_snapshot_empty_sorted_filtered_and_does_not_mutate_inputs():
    states = [state("car-2", bridge_connected=False), state("car-1")]
    before = deepcopy(states)
    assert snapshot([], NOW) == {"type": "fleet_snapshot", "ts": NOW, "vehicles": []}
    result = snapshot(states, NOW)
    assert [item["vehicle_id"] for item in result["vehicles"]] == ["car-1", "car-2"]
    assert all(item["position_stale"] is True for item in result["vehicles"])
    assert snapshot(states, NOW, vehicle_id="car-2")["vehicles"] == [result["vehicles"][1]]
    assert snapshot(states, NOW, vehicle_id="missing")["vehicles"] == []
    assert states == before


def test_configured_stale_window_and_explicit_disconnect_survive_staleness():
    item = state(received_at_ms=NOW - 1001, bridge_connected=False)
    vehicle = snapshot([item], NOW, stale_s=1)["vehicles"][0]
    assert vehicle["stale"] is True
    assert vehicle["online"] is False
    assert vehicle["bridge_connected"] is False


def test_new_sample_invalidates_old_offline_after_missed_reconnect_status():
    item = state(bridge_connected=False, bridge_received_at_ms=NOW-1000)
    vehicle = snapshot([item], NOW)["vehicles"][0]
    assert vehicle["online"] is True
    assert vehicle["bridge_connected"] is None


@pytest.mark.parametrize("fields", [
    {"telemetry": {"ts": NOW-2000, "online": True}},
    {"received_at_ms": NOW-2000},
    {"telemetry": {"ts": NOW-60000, "online": True}},
    {"telemetry": None},
])
def test_queued_or_old_sample_cannot_invalidate_offline(fields):
    item = state(bridge_connected=False, bridge_received_at_ms=NOW-1000, **fields)
    vehicle = snapshot([item], NOW)["vehicles"][0]
    assert vehicle["online"] is False
    assert vehicle["bridge_connected"] is False
