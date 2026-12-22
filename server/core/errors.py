import logging
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from server.schemas.common import ApiResponse
from server.core.logging_config import operation_log
from server.core.result_code import ResultCode

logger = logging.getLogger(__name__)


def _error_response(
    request: Request,
    status_code: int,
    message: str,
    data: Any = None,
) -> JSONResponse:
    request.state.result_message = message
    body = ApiResponse[Any](
        code=status_code,
        message=message,
        data=data,
        trace_id=getattr(request.state, "trace_id", ""),
    )
    return JSONResponse(status_code=status_code, content=body.model_dump(mode="json"))


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        errors = [
            {key: value for key, value in error.items() if key in {"loc", "msg", "type"}}
            for error in exc.errors()
        ]
        return _error_response(request, 422, "Request validation failed", errors)

    @app.exception_handler(StarletteHTTPException)
    async def http_error(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        message = exc.detail if isinstance(exc.detail, str) else "HTTP request failed"
        return _error_response(request, exc.status_code, message, None)

    @app.exception_handler(Exception)
    async def unexpected_error(request: Request, exc: Exception) -> JSONResponse:
        operation_log(logger, ResultCode.INTERNAL_ERROR,
                      f"exception={type(exc).__name__} trace_id={getattr(request.state, 'trace_id', '')}")
        return _error_response(request, 500, "Internal server error", None)
