"""SQL for the usage query: the rollup merged with pending deltas."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Literal

import asyncpg

from usage_meter.db import DbConn

Granularity = Literal["hour", "day", "month", "total"]


def usage_sql(*, total: bool, with_meter_filter: bool) -> str:
    """One of the four statement variants. Parameters, in order:

    $1 tenant_id, $2 from, $3 to, then $4 meters (only with the filter), then
    the date_trunc unit (only when not total).

    Every delta is either in usage_hourly or in rollup_pending at any snapshot
    (the fold moves it in one transaction), so this single statement sees each
    exactly once. Two variants instead of "$4 IS NULL OR meter = ANY($4)", so a
    generic prepared plan can still use the meter column of the index.
    """
    meter_filter = "\n      AND meter = ANY($4::text[])" if with_meter_filter else ""
    unit = "$5" if with_meter_filter else "$4"
    period = "" if total else f"\n       date_trunc({unit}::text, bucket, 'UTC') AS period_start,"
    group_by = "meter" if total else "meter, period_start"
    # Only fixed fragments chosen by two booleans are interpolated; values are bind parameters.
    return f"""
SELECT meter,{period}
       sum(value_sum)           AS value_sum,
       sum(event_count)::bigint AS event_count,
       min(value_min)           AS value_min,
       max(value_max)           AS value_max
FROM (
    SELECT meter, bucket, value_sum, event_count, value_min, value_max
    FROM usage_hourly
    WHERE tenant_id = $1 AND bucket >= $2 AND bucket < $3{meter_filter}
    UNION ALL
    SELECT meter, bucket, value_sum, event_count, value_min, value_max
    FROM rollup_pending
    WHERE tenant_id = $1 AND bucket >= $2 AND bucket < $3{meter_filter}
) AS src
GROUP BY {group_by}
ORDER BY {group_by}
"""  # noqa: S608


_STATEMENTS = {
    (total, with_meters): usage_sql(total=total, with_meter_filter=with_meters)
    for total in (False, True)
    for with_meters in (False, True)
}


def usage_statement(
    tenant_id: int,
    start: datetime,
    end: datetime,
    granularity: Granularity,
    meters: Sequence[str] | None,
) -> tuple[str, list[object]]:
    """The statement variant and its arguments (also used by scripts/explain_plans.py)."""
    total = granularity == "total"
    args: list[object] = [tenant_id, start, end]
    if meters:
        args.append(list(meters))
    if not total:
        args.append(granularity)
    return _STATEMENTS[(total, bool(meters))], args


async def query_usage(
    conn: DbConn,
    tenant_id: int,
    start: datetime,
    end: datetime,
    granularity: Granularity,
    meters: Sequence[str] | None,
) -> list[asyncpg.Record]:
    """Usage for one tenant over [start, end). Run inside tenant_txn for that tenant."""
    sql, args = usage_statement(tenant_id, start, end, granularity, meters)
    return await conn.fetch(sql, *args)
