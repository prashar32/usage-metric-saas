"""POST /v1/events: batch ingest."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Request, status
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError

from usage_meter.auth import Principal, require_scope
from usage_meter.config import Settings, get_settings
from usage_meter.db import tenant_txn
from usage_meter.schemas import AcceptanceWindow, IngestRequest, IngestResult
from usage_meter.store.events import insert_events

MAX_BODY_BYTES = 1024 * 1024


def _inline_defs(schema: dict[str, Any]) -> dict[str, Any]:
    """Inline pydantic's local $defs, so the schema stands alone inside openapi_extra.

    A "#/$defs/..." ref would otherwise resolve against the OpenAPI document root.
    """
    defs = schema.pop("$defs", {})

    def resolve(node: Any, seen: frozenset[str]) -> Any:
        if isinstance(node, dict):
            ref = node.get("$ref")
            if isinstance(ref, str) and ref.startswith("#/$defs/"):
                name = ref.removeprefix("#/$defs/")
                if name in seen:
                    raise ValueError(f"recursive schema {name} cannot be inlined")
                return resolve(defs[name], seen | {name})
            return {key: resolve(value, seen) for key, value in node.items()}
        if isinstance(node, list):
            return [resolve(item, seen) for item in node]
        return node

    resolved: dict[str, Any] = resolve(schema, frozenset())
    return resolved


# The endpoint reads the raw body itself (to enforce the size limit while
# reading), so FastAPI cannot infer the request schema; it is declared here.
_REQUEST_BODY_DOC = {
    "requestBody": {
        "required": True,
        "content": {
            "application/json": {"schema": _inline_defs(IngestRequest.model_json_schema())}
        },
    }
}

router = APIRouter(prefix="/v1", tags=["ingest"])


def utcnow() -> datetime:
    """The request's notion of now. A dependency, so tests can pin it."""
    return datetime.now(UTC)


def _too_large() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_413_CONTENT_TOO_LARGE,
        detail=f"Request body exceeds {MAX_BODY_BYTES} bytes",
    )


async def read_body_limited(request: Request, limit: int = MAX_BODY_BYTES) -> bytes:
    """Read the body, failing with 413 as soon as it exceeds ``limit``.

    Content-Length is only a fast path: the limit is enforced on the bytes
    actually received, so chunked bodies without a length are covered too.
    """
    declared = request.headers.get("content-length")
    if declared is not None and declared.isdigit() and int(declared) > limit:
        raise _too_large()
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > limit:
            raise _too_large()
    return bytes(body)


@router.post(
    "/events",
    openapi_extra=_REQUEST_BODY_DOC,
    responses={
        401: {"description": "Missing or invalid API key"},
        403: {"description": "API key lacks the ingest scope"},
        413: {"description": "Body larger than 1 MB"},
        422: {"description": "At least one event is invalid; nothing was stored"},
        503: {"description": "Database unavailable; retry after Retry-After seconds"},
    },
)
async def ingest_events(
    request: Request,
    principal: Annotated[Principal, Depends(require_scope("ingest"))],
    settings: Annotated[Settings, Depends(get_settings)],
    now: Annotated[datetime, Depends(utcnow)],
) -> IngestResult:
    """Store a batch of 1 to 1000 events. Retrying the same batch is always safe.

    Body: ``{"events": [{"event_id", "meter", "occurred_at", "value", "properties"?}]}``
    """
    body = await read_body_limited(request)
    window = AcceptanceWindow(
        earliest=now - timedelta(days=settings.accept_window_days),
        latest=now + timedelta(seconds=settings.future_skew_seconds),
    )
    try:
        batch = IngestRequest.model_validate_json(body, context={"window": window})
    except ValidationError as exc:
        # Same shape as FastAPI's own 422s, with the batch index in each loc.
        errors = exc.errors(include_url=False, include_context=False, include_input=False)
        raise RequestValidationError(
            [{**error, "loc": ("body", *error["loc"])} for error in errors]
        ) from exc

    async with tenant_txn(
        request.app.state.pool, principal.tenant_id, acquire_timeout=settings.db_acquire_timeout
    ) as conn:
        accepted = await insert_events(conn, principal.tenant_id, batch.events)
    return IngestResult(accepted=accepted, duplicates=len(batch.events) - accepted)
