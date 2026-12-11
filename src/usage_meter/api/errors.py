"""App-wide mapping of database-unavailable errors to 503."""

from __future__ import annotations

import logging
import socket

import asyncpg
from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

log = logging.getLogger(__name__)

RETRY_AFTER_SECONDS = 5
UNAVAILABLE_DETAIL = "Database unavailable, retry later"

# Errors that mean "the database cannot serve us right now", from any endpoint
# or dependency. Deliberately not here: QueryCanceledError (statement_timeout)
# and other query errors, which are about the request, not availability; and
# OSErrors that are not about connecting (a full disk, a missing file), which
# stay ordinary 500s.
CONNECTION_OS_ERRORS: tuple[type[OSError], ...] = (
    ConnectionError,  # refused, reset, aborted
    TimeoutError,  # connect timeouts and pool acquire timeouts
    socket.gaierror,  # the database host name does not resolve
)
# asyncio's create_connection tries every address a host resolves to (for
# localhost: ::1 and 127.0.0.1). When they all fail with different errors it
# raises a plain OSError with this prefix instead of a ConnectionError.
_MULTIPLE_CONNECT_ERRORS_PREFIX = "Multiple exceptions:"

DB_UNAVAILABLE_ERRORS: tuple[type[Exception], ...] = (
    *CONNECTION_OS_ERRORS,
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


def is_connection_failure(exc: Exception) -> bool:
    """True for an OSError that is about reaching the database, not some other I/O."""
    return isinstance(exc, CONNECTION_OS_ERRORS) or (
        isinstance(exc, OSError) and str(exc).startswith(_MULTIPLE_CONNECT_ERRORS_PREFIX)
    )


async def other_os_error(request: Request, exc: Exception) -> JSONResponse:
    """Plain OSErrors: 503 only for asyncio's multi-address connect failure.

    Anything else is re-raised, so it reaches the server error handler as a 500.
    """
    if is_connection_failure(exc):
        return await database_unavailable(request, exc)
    raise exc


def register_error_handlers(app: FastAPI) -> None:
    for error in DB_UNAVAILABLE_ERRORS:
        app.add_exception_handler(error, database_unavailable)
    # More specific handlers above win for their subclasses; this one only sees
    # OSErrors that are none of them.
    app.add_exception_handler(OSError, other_os_error)
