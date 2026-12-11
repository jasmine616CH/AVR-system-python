"""Validate the vehicle wire contract and derive display-time freshness."""
import hashlib
import json
import re
import uuid

from pydantic import ValidationError
from server.module.vehicle.dto.telemetry_dto import TelemetryMessage, BridgeStatus

VEHICLE_ID = r'[A-Za-z0-9_-]{1,64}'
TOPIC = re.compile(r'^vehicles/(' + VEHICLE_ID + r')/(telemetry|status)$')


def parse_event(topic, data, *, retained=False, received_at_ms, max_bytes=16384):
    match = TOPIC.fullmatch(topic)
    if not match or not isinstance(data, bytes) or len(data) > max_bytes:
        raise ValueError('invalid topic or message size')
    vehicle_id, kind = match.groups()
    if kind == 'telemetry' and retained:
        raise ValueError('retained telemetry cannot establish live state')
    try:
        raw = json.loads(data, parse_constant=lambda value: (_ for _ in ()).throw(ValueError(value)))
        if kind == 'telemetry':
            payload = TelemetryMessage.model_validate(raw).payload.model_dump(exclude_none=True)
            if payload['ts'] > received_at_ms + 5000:
                raise ValueError('telemetry timestamp is too far in the future')
        else:
            payload = BridgeStatus.model_validate(raw).model_dump()
    except (UnicodeDecodeError, ValueError, ValidationError, RecursionError) as error:
        raise ValueError('invalid MQTT JSON contract') from error
    event_id = str(uuid.uuid4())
    canonical = json.dumps(payload, sort_keys=True, separators=(',', ':'), allow_nan=False)
    # Status has no source timestamp: identical online/offline transitions at
    # different connections must never be deduplicated by payload alone.
    key = hashlib.sha256(f'{vehicle_id}/{kind}/{canonical}'.encode()).hexdigest() if kind == 'telemetry' else event_id
    return dict(event_id=event_id, event_key=key, vehicle_id=vehicle_id, kind=kind,
                payload=payload, received_at_ms=received_at_ms, retained=bool(retained))


def snapshot(states, now_ms, stale_s=15.0, vehicle_id=None):
    cutoff = stale_s * 1000
    vehicles = []
    for state in sorted(states, key=lambda item: item['vehicle_id']):
        if vehicle_id and state['vehicle_id'] != vehicle_id:
            continue
        payload = state.get('telemetry')
        received = state.get('received_at_ms')
        fresh = (payload is not None and received is not None
                 and 0 <= now_ms - received <= cutoff
                 and -5000 <= now_ms - payload['ts'] <= cutoff)
        bridge = state.get('bridge_connected')
        bridge_received = state.get('bridge_received_at_ms')
        # A fresh sample taken AND received after an old offline observation
        # invalidates that observation even if reconnect status was only retained.
        if (bridge is False and fresh and bridge_received is not None
                and received > bridge_received and payload['ts'] > bridge_received):
            bridge = None
        if not fresh and bridge is True:
            bridge = None
        online = bool(fresh and payload.get('online') and bridge is not False)
        position = state.get('last_position')
        position_received = state.get('position_received_at_ms')
        position_fresh = bool(position and position_received is not None
                              and 0 <= now_ms - position_received <= cutoff
                              and -5000 <= now_ms - position['ts'] <= cutoff)
        vehicles.append(dict(vehicle_id=state['vehicle_id'], online=online,
                             bridge_connected=bridge, stale=not fresh,
                             received_at_ms=received, telemetry=payload,
                             last_position=position, position_stale=not position_fresh))
    return {'type': 'fleet_snapshot', 'ts': now_ms, 'vehicles': vehicles}
