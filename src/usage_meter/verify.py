"""verify-rollup: compare the rollup with raw events, in one statement."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any

from usage_meter.db import DbConn

# One statement, so one snapshot: every delta is either still in
# rollup_pending or already in usage_hourly, never both and never neither.
# The range filters apply to occurred_at for raw events and to bucket for the
# rollup tables, so --from/--to must be hour-aligned to compare like with like.
_VERIFY = """
WITH raw AS (
    SELECT tenant_id, meter, date_trunc('hour', occurred_at, 'UTC') AS bucket,
           sum(value) AS value_sum, count(*) AS event_count,
           min(value) AS value_min, max(value) AS value_max
    FROM events
    WHERE ($1::bigint IS NULL OR tenant_id = $1)
      AND ($2::timestamptz IS NULL OR occurred_at >= $2)
      AND ($3::timestamptz IS NULL OR occurred_at < $3)
    GROUP BY 1, 2, 3
),
merged AS (
    SELECT tenant_id, meter, bucket,
           sum(value_sum) AS value_sum, sum(event_count)::bigint AS event_count,
           min(value_min) AS value_min, max(value_max) AS value_max
    FROM (
        SELECT tenant_id, meter, bucket, value_sum, event_count, value_min, value_max
        FROM usage_hourly
        WHERE ($1::bigint IS NULL OR tenant_id = $1)
          AND ($2::timestamptz IS NULL OR bucket >= $2)
          AND ($3::timestamptz IS NULL OR bucket < $3)
        UNION ALL
        SELECT tenant_id, meter, bucket, value_sum, event_count, value_min, value_max
        FROM rollup_pending
        WHERE ($1::bigint IS NULL OR tenant_id = $1)
          AND ($2::timestamptz IS NULL OR bucket >= $2)
          AND ($3::timestamptz IS NULL OR bucket < $3)
    ) AS src
    GROUP BY 1, 2, 3
),
joined AS (
    SELECT coalesce(r.tenant_id, m.tenant_id) AS tenant_id,
           coalesce(r.meter, m.meter)         AS meter,
           coalesce(r.bucket, m.bucket)       AS bucket,
           r.value_sum AS raw_sum,    r.event_count AS raw_count,
           r.value_min AS raw_min,    r.value_max   AS raw_max,
           m.value_sum AS rollup_sum, m.event_count AS rollup_count,
           m.value_min AS rollup_min, m.value_max   AS rollup_max
    FROM raw AS r
    FULL OUTER JOIN merged AS m
      ON m.tenant_id = r.tenant_id AND m.meter = r.meter AND m.bucket = r.bucket
),
bad AS (
    SELECT *
    FROM joined
    WHERE (raw_sum, raw_count, raw_min, raw_max)
          IS DISTINCT FROM (rollup_sum, rollup_count, rollup_min, rollup_max)
)
SELECT (SELECT count(*) FROM joined) AS checked,
       (SELECT count(*) FROM bad)    AS mismatch_count,
       (SELECT coalesce(json_agg(b ORDER BY b.tenant_id, b.meter, b.bucket), '[]'::json)
        FROM (SELECT * FROM bad ORDER BY tenant_id, meter, bucket LIMIT $4) AS b) AS mismatches
"""

MAX_REPORTED = 1000


@dataclass(frozen=True)
class VerifyResult:
    checked: int  # (tenant, meter, bucket) keys compared
    mismatch_count: int
    mismatches: list[dict[str, Any]]  # at most MAX_REPORTED, in key order

    @property
    def ok(self) -> bool:
        return self.mismatch_count == 0


async def verify_rollup(
    conn: DbConn,
    *,
    tenant_id: int | None = None,
    start: datetime | None = None,
    end: datetime | None = None,
    max_reported: int = MAX_REPORTED,
) -> VerifyResult:
    """Run as meter_owner (all tenants, no RLS) or inside tenant_txn."""
    row = await conn.fetchrow(_VERIFY, tenant_id, start, end, max_reported)
    assert row is not None  # noqa: S101 - a SELECT without FROM always returns one row
    return VerifyResult(
        checked=row["checked"],
        mismatch_count=row["mismatch_count"],
        mismatches=json.loads(row["mismatches"], parse_float=Decimal),
    )


def format_mismatch(m: dict[str, Any]) -> str:
    return (
        f"tenant={m['tenant_id']} meter={m['meter']} bucket={m['bucket']} "
        f"raw(sum={m['raw_sum']} count={m['raw_count']} min={m['raw_min']} max={m['raw_max']}) "
        f"rollup(sum={m['rollup_sum']} count={m['rollup_count']} "
        f"min={m['rollup_min']} max={m['rollup_max']})"
    )
