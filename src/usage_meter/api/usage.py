"""GET /v1/usage: a tenant's usage over a UTC time range."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query, Request
from fastapi.exceptions import RequestValidationError
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints

from usage_meter.auth import Principal, require_scope
from usage_meter.config import Settings, get_settings
from usage_meter.db import tenant_txn
from usage_meter.store.usage import Granularity, query_usage

router = APIRouter(prefix="/v1", tags=["usage"])

MeterName = Annotated[str, StringConstraints(pattern=r"^[a-z0-9][a-z0-9_.-]{0,63}$")]


class UsageRow(BaseModel):
    meter: str
    period_start: datetime | None = Field(
        default=None, description="Start of the UTC hour, day or month. Absent for total."
    )
    # Decimals serialize as JSON strings, so they stay exact.
    sum: Decimal
    count: int
    min: Decimal
    max: Decimal


class UsageResponse(BaseModel):
    model_config = ConfigDict(serialize_by_alias=True)

    start: datetime = Field(alias="from")
    end: datetime = Field(alias="to")
    granularity: Granularity
    data: list[UsageRow]


def _error(field: str, message: str) -> dict[str, Any]:
    return {"type": "value_error", "loc": ("query", field), "msg": message}


def _check_range(start: datetime, end: datetime, max_days: int) -> None:
    errors = [
        _error(field, f"{field} must be on a whole UTC hour")
        for field, value in (("from", start), ("to", end))
        if value.astimezone(UTC).replace(minute=0, second=0, microsecond=0) != value
    ]
    if start >= end:
        errors.append(_error("to", "to must be after from"))
    elif end - start > timedelta(days=max_days):
        errors.append(_error("to", f"the range must span at most {max_days} days"))
    if errors:
        raise RequestValidationError(errors)


@router.get(
    "/usage",
    response_model_exclude_none=True,
    responses={
        401: {"description": "Missing or invalid API key"},
        403: {"description": "API key lacks the read scope"},
        422: {"description": "Invalid query parameters"},
        503: {"description": "Database unavailable; retry after Retry-After seconds"},
    },
)
async def get_usage(
    request: Request,
    principal: Annotated[Principal, Depends(require_scope("read"))],
    settings: Annotated[Settings, Depends(get_settings)],
    start: Annotated[
        AwareDatetime,
        Query(alias="from", description="Inclusive. A whole UTC hour, with an offset."),
    ],
    end: Annotated[
        AwareDatetime, Query(alias="to", description="Exclusive. A whole UTC hour, with an offset.")
    ],
    granularity: Annotated[Granularity, Query(description="UTC periods, or one total")],
    meter: Annotated[
        list[MeterName] | None, Query(description="Repeatable. Omit for all meters.")
    ] = None,
) -> UsageResponse:
    """Sum, count, min and max per meter, for the calling key's tenant only.

    Exact and current: deltas not yet folded into the hourly rollup are included.

    Partial periods: only usage inside [from, to) is counted. With granularity
    day or month, the first and last periods are therefore clipped when from
    or to falls inside a day or month, and their period_start is still the
    start of that UTC day or month. For example, from=2026-12-01T10:00:00Z with
    granularity=day returns a 2026-12-01T00:00:00Z period covering 10:00-24:00.
    """
    _check_range(start, end, settings.usage_max_range_days)
    async with tenant_txn(
        request.app.state.pool, principal.tenant_id, acquire_timeout=settings.db_acquire_timeout
    ) as conn:
        rows = await query_usage(conn, principal.tenant_id, start, end, granularity, meter)
    return UsageResponse.model_validate(
        {
            "from": start,
            "to": end,
            "granularity": granularity,
            "data": [
                UsageRow(
                    meter=row["meter"],
                    period_start=None if granularity == "total" else row["period_start"],
                    sum=row["value_sum"],
                    count=row["event_count"],
                    min=row["value_min"],
                    max=row["value_max"],
                )
                for row in rows
            ],
        }
    )
