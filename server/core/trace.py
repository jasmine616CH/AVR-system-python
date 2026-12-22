import re
import logging
import time
from uuid import uuid4

from fastapi import FastAPI, Request
from server.core.result_code import ResultCode

TRACE_ID_PATTERN = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
logger = logging.getLogger(__name__)


def install_trace_middleware(app: FastAPI) -> None:
    @app.middleware("http")
    async def add_trace_id(request: Request, call_next):
        supplied_id = request.headers.get("X-Trace-Id", "")
        trace_id = supplied_id if TRACE_ID_PATTERN.fullmatch(supplied_id) else uuid4().hex
        request.state.trace_id = trace_id
        started = time.monotonic()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            response.headers["X-Trace-Id"] = trace_id
            return response
        finally:
            route = getattr(request.scope.get("route"), "path", "<未匹配接口>")
            message = ResultCode.from_http_status(status).message
            reason = getattr(request.state, "result_message", "")
            level = logging.ERROR if status >= 500 else logging.WARNING if status >= 400 else logging.INFO
            logger.log(level, "%s：%s | reason=%s method=%s route=%s durationMs=%.2f trace_id=%s", status,
                       message, reason, request.method, route, (time.monotonic() - started) * 1000, trace_id)
