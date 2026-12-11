"""App-wide mapping of database-unavailable errors to 503."""

from __future__ import annotations

import logging

import asyncpg
from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

log = logging.getLogger(__name__)

RETRY_AFTER_SECONDS = 5
UNAVAILABLE_DETAIL = "Database unavailable, retry later"

# Errors that mean "the database cannot serve us right now", from any endpoint
# or dependency. Deliberately not here: QueryCanceledError (statement_timeout)
# and other query errors, which are about the request, not availability.
DB_UNAVAILABLE_ERRORS: tuple[type[Exception], ...] = (
    # Connection refused or reset, DNS failure, and TimeoutError (a subclass):
    # connect timeouts and pool acquire timeouts.
    OSError,
    # SQLSTATE class 08, including a connection lost mid-request.
    asyncpg.PostgresConnectionError,
    asyncpg.TooManyConnectionsError,  # 53300
    asyncpg.CannotConnectNowError,  # 57P03: starting up or shutting down
    asyncpg.AdminShutdownError,  # 57P01
    asyncpg.CrashShutdownError,  # 57P02
)


async def database_unavailable(request: Request, exc: Exception) -> JSONResponse:
    log.warning(
        "database unavailable during %s %s: %s: %s",
        request.method,
        request.url.path,
        type(exc).__name__,
        exc,
    )
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content={"detail": UNAVAILABLE_DETAIL},
        headers={"Retry-After": str(RETRY_AFTER_SECONDS)},
    )


def register_error_handlers(app: FastAPI) -> None:
    for error in DB_UNAVAILABLE_ERRORS:
        app.add_exception_handler(error, database_unavailable)
