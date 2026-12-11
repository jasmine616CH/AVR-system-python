from typing import Generic, TypeVar

from pydantic import BaseModel

DataT = TypeVar("DataT")


class ApiResponse(BaseModel, Generic[DataT]):
    code: int
    message: str
    data: DataT | None = None
    trace_id: str


def success(data: DataT, trace_id: str, message: str = "ok") -> ApiResponse[DataT]:
    return ApiResponse(code=0, message=message, data=data, trace_id=trace_id)
