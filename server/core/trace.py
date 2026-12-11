import re
from uuid import uuid4

from fastapi import FastAPI, Request

TRACE_ID_PATTERN = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


def install_trace_middleware(app: FastAPI) -> None:
    @app.middleware("http")
    async def add_trace_id(request: Request, call_next):
        supplied_id = request.headers.get("X-Trace-Id", "")
        trace_id = supplied_id if TRACE_ID_PATTERN.fullmatch(supplied_id) else uuid4().hex
        request.state.trace_id = trace_id

        response = await call_next(request)
        response.headers["X-Trace-Id"] = trace_id
        return response
