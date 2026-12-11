"""Synthetic store for Java/Python HTTP contract verification; never uses a broker or database.

Run from the Python project root:
python -m uvicorn --app-dir tests contract_fixture:app --host 127.0.0.1 --port 18765
"""
import time

from server.core.config import Settings
from server.main import create_app
from server.module.vehicle.service.telemetry_runtime import TelemetryRuntime


class ContractStore:
    async def list_states(self):
        now = time.time_ns() // 1_000_000
        return [{
            "vehicle_id": "contract-car", "telemetry": {"ts": now, "online": True, "speed": 3.6},
            "received_at_ms": now, "last_position": None,
            "position_received_at_ms": None, "bridge_connected": None,
        }]

    async def history(self, vehicle_id, start_ms, end_ms, limit):
        return [{"id": 9007199254740993, "vehicle_id": vehicle_id, "received_at_ms": 20,
                 "payload": {"ts": 10, "online": True}, "retained": False}]


app = create_app(Settings(_env_file=None, internal_service_key="local-contract-test-key"))
runtime = TelemetryRuntime(app.state.settings, store_factory=lambda *_: ContractStore())
app.state.vehicle_runtime = runtime
