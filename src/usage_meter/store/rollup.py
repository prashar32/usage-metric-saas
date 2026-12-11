"""SQL for the rollup worker: folding deltas into usage_hourly."""

from __future__ import annotations

from dataclasses import dataclass

from usage_meter.db import DbConn

# The fold from docs/design.md section 5, as one statement (so one transaction):
#
# - batch: claim the oldest deltas; SKIP LOCKED lets several workers drain in
#   parallel without waiting on each other.
# - drained: delete them, returning their aggregates. Deleting and adding in
#   one transaction applies each delta exactly once.
# - grouped: one row per key, so the upsert never touches a row twice ("ON
#   CONFLICT DO UPDATE command cannot affect row a second time").
# - upserted: ORDER BY key, so concurrent workers lock usage_hourly rows in
#   the same order and cannot deadlock. Sum, count, min and max all merge in
#   any order.
#
# The outer SELECT only reports how many deltas were drained (to decide
# whether to run again) and how many buckets were written.
_FOLD = """
WITH batch AS (
    SELECT id
    FROM rollup_pending
    ORDER BY id
    LIMIT $1
    FOR UPDATE SKIP LOCKED
),
drained AS (
    DELETE FROM rollup_pending AS p
    USING batch AS b
    WHERE p.id = b.id
    RETURNING p.tenant_id, p.meter, p.bucket,
              p.value_sum, p.event_count, p.value_min, p.value_max
),
grouped AS (
    SELECT tenant_id, meter, bucket,
           sum(value_sum)   AS value_sum,
           sum(event_count) AS event_count,
           min(value_min)   AS value_min,
           max(value_max)   AS value_max
    FROM drained
    GROUP BY tenant_id, meter, bucket
),
upserted AS (
    INSERT INTO usage_hourly AS u
        (tenant_id, meter, bucket, value_sum, event_count, value_min, value_max)
    SELECT tenant_id, meter, bucket, value_sum, event_count, value_min, value_max
    FROM grouped
    ORDER BY tenant_id, meter, bucket
    ON CONFLICT (tenant_id, meter, bucket) DO UPDATE
    SET value_sum   = u.value_sum + EXCLUDED.value_sum,
        event_count = u.event_count + EXCLUDED.event_count,
        value_min   = LEAST(u.value_min, EXCLUDED.value_min),
        value_max   = GREATEST(u.value_max, EXCLUDED.value_max),
        updated_at  = now()
    RETURNING 1
)
SELECT (SELECT count(*) FROM drained)  AS deltas,
       (SELECT count(*) FROM upserted) AS buckets
"""

_QUEUE_STATS = """
SELECT count(*) AS depth,
       coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8 AS lag_seconds
FROM rollup_pending
"""


@dataclass(frozen=True)
class FoldResult:
    deltas: int  # rollup_pending rows drained
    buckets: int  # usage_hourly rows inserted or updated


@dataclass(frozen=True)
class QueueStats:
    depth: int
    lag_seconds: float  # age of the oldest pending delta; 0 when empty


FOLD_SQL = _FOLD  # for scripts/explain_plans.py


async def fold_once(conn: DbConn, batch_size: int) -> FoldResult:
    """Fold up to ``batch_size`` pending deltas into usage_hourly. Runs as meter_owner."""
    row = await conn.fetchrow(_FOLD, batch_size)
    assert row is not None  # noqa: S101 - a SELECT without FROM always returns one row
    return FoldResult(deltas=row["deltas"], buckets=row["buckets"])


async def fold_until_empty(conn: DbConn, batch_size: int) -> int:
    """Fold until a pass drains nothing. Returns the total deltas drained."""
    total = 0
    while (result := await fold_once(conn, batch_size)).deltas:
        total += result.deltas
    return total


async def queue_stats(conn: DbConn) -> QueueStats:
    row = await conn.fetchrow(_QUEUE_STATS)
    assert row is not None  # noqa: S101 - an aggregate without GROUP BY returns one row
    return QueueStats(depth=row["depth"], lag_seconds=row["lag_seconds"])
