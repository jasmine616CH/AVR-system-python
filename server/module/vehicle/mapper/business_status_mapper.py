"""Write validated MQTT data into the user's existing vehicle status table.

All operations use the caller's PostgreSQL transaction. The business table is
owned by database migrations; this mapper never creates or alters that table.
"""
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, localcontext
import logging
import json
import time

from server.module.vehicle.service.telemetry_protocol import snapshot

logger = logging.getLogger(__name__)


def _decimal(value, places: str, maximum: str):
    if value is None:
        return None
    with localcontext() as context:
        context.prec = 40
        result = Decimal(str(value)).quantize(Decimal(places), rounding=ROUND_HALF_UP)
    if not result.is_finite() or result < 0 or result > Decimal(maximum):
        raise ValueError("Value exceeds business column precision")
    return result


class BusinessStatusMapper:
    def __init__(self, stale_s: float = 15.0):
        self.stale_s = stale_s

    async def binding(self, connection, mqtt_vehicle_id: str) -> int:
        bindings = await connection.fetch(
            """SELECT d.vehicle_id
               FROM vehicle.vehicle_device d
               JOIN vehicle.vehicel v ON v.vehicel_id = d.vehicle_id
               WHERE upper(d.protocol) = 'MQTT'
                 AND jsonb_typeof(d.endpoint_config) = 'object'
                 AND CASE WHEN d.endpoint_config ? 'mqtt_vehicle_id'
                     THEN CASE WHEN jsonb_typeof(d.endpoint_config->'mqtt_vehicle_id') = 'string'
                               THEN d.endpoint_config->>'mqtt_vehicle_id' END
                     ELSE d.vehicle_sn END = $1
               ORDER BY d.vehicle_device_id LIMIT 2 FOR UPDATE OF d""",
            mqtt_vehicle_id,
        )
        if len(bindings) != 1:
            raise VehicleBindingError("MQTT device is unbound or ambiguous")
        return bindings[0]["vehicle_id"]

    async def write(self, connection, vehicle_id: int, event: dict,
                    state: dict, business_status: bool) -> int:
        report = snapshot([state],time.time_ns() // 1_000_000,self.stale_s)["vehicles"][0]
        payload = event["payload"] if event["kind"] == "telemetry" else {}
        position = payload.get("position") or {}
        try:
            with localcontext() as context:
                context.prec = 40
                speed = None if payload.get("speed") is None else Decimal(str(payload["speed"])) / Decimal("3.6")
            speed = _decimal(speed,"0.001","99999.999")
            battery = _decimal(payload.get("battery"),"0.01","100")
        except (InvalidOperation,ValueError):
            # Keep the source event, but never show an unrepresentable value
            # as the current business state or silently clip it.
            speed = battery = None
            business_status = False
            logger.warning("Out-of-range business values retained in raw MQTT metadata")
        return await connection.fetchval(
            """INSERT INTO vehicle.vehicle_status_history
               (vehicle_id,online_status,run_status,location,speed_mps,battery_pct,mqtt_data)
               VALUES ($1,$2,0,
                 CASE WHEN $3::double precision IS NULL OR $4::double precision IS NULL THEN NULL
                      ELSE ST_SetSRID(ST_MakePoint($3::double precision,$4::double precision),4326)::geography END,
                 $5::numeric,$6::numeric,$7::jsonb)
               RETURNING status_record_id""",
            vehicle_id,1 if report["online"] else 2,
            Decimal(str(position["lng"])) if "lng" in position else None,
            Decimal(str(position["lat"])) if "lat" in position else None,
            speed,battery,json.dumps({"event":event,"state":state,"business_status":business_status},
                                     ensure_ascii=False,allow_nan=False),
        )


class VehicleBindingError(RuntimeError):
    """The MQTT message must remain unacknowledged until binding is repaired."""
