"""Upstream failure logging and safe error responses.

Clients get ``{"error": ..., "provider": ...}``. Raw exception text and full
upstream URLs stay in the server log (only the hostname is kept).
"""

from __future__ import annotations

import logging
from typing import Any
from urllib.parse import urlparse

import httpx
from fastapi.responses import JSONResponse

logger = logging.getLogger("choco.upstream")


def _safe_context_value(value: Any) -> str:
    text = str(value)
    parsed = urlparse(text)
    if parsed.scheme in {"http", "https"} and parsed.hostname:
        return parsed.hostname
    return text[:120]


def log_upstream_failure(
    provider: str,
    operation: str,
    exc: BaseException | None = None,
    *,
    level: int = logging.WARNING,
    **context: Any,
) -> None:
    fields = [f"provider={provider}", f"operation={operation}"]
    if exc is not None:
        fields.append(f"error_type={type(exc).__name__}")
        if isinstance(exc, httpx.HTTPStatusError):
            fields.append(f"upstream_status={exc.response.status_code}")
        elif isinstance(exc, httpx.TimeoutException):
            fields.append("upstream_status=timeout")
    for key, value in context.items():
        if value is not None:
            fields.append(f"{key}={_safe_context_value(value)}")
    logger.log(level, "upstream failure %s", " ".join(fields))


def upstream_error(
    provider: str,
    operation: str,
    exc: BaseException | None = None,
    *,
    message: str = "上流サービスから取得できませんでした",
    status_code: int = 502,
    **context: Any,
) -> JSONResponse:
    log_upstream_failure(provider, operation, exc, **context)
    return JSONResponse(
        {"error": message, "provider": provider},
        status_code=status_code,
    )
