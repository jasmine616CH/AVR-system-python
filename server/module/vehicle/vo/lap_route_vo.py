from typing import Literal

from pydantic import BaseModel


class LapRouteVO(BaseModel):
    recording_id: str
    vehicle_id: str
    task_id: str
    lap: int
    status: Literal['recording', 'sealing', 'completed', 'interrupted', 'empty']
    started_ts_ms: int
    last_ts_ms: int
    point_count: int
    completion_reason: str | None = None
    csv_name: str | None = None
