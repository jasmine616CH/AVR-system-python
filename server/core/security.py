import secrets
from typing import Annotated

from fastapi import Header, HTTPException, Request, status

from server.core.config import Settings


async def require_service_key(
    request: Request,
    service_key: Annotated[str | None, Header(alias="X-Service-Key")] = None,
) -> None:
    settings: Settings = request.app.state.settings
    if not settings.internal_service_key:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Internal service authentication is not configured",
        )
    if service_key is None or not secrets.compare_digest(service_key, settings.internal_service_key):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid service credentials",
        )
