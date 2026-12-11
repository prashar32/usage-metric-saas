"""SQL for the ingest path: events plus their rollup deltas."""

from __future__ import annotations

from collections.abc import Sequence

from usage_meter.db import DbConn
from usage_meter.schemas import EventIn, properties_json

# One statement, one round trip for the data, so the events and their deltas
# commit together: a delta is visible if and only if its events are.
#
# - ORDER BY gives every batch the same lock order, so overlapping batches
#   cannot deadlock; ord makes the first occurrence win when one batch
#   repeats an identity.
# - DO NOTHING skips duplicates, against stored rows and within the batch.
# - RETURNING yields only rows actually inserted, so a retried batch adds no
#   deltas.
_INSERT_EVENTS_AND_DELTAS = """
WITH ins AS (
    INSERT INTO events (tenant_id, event_id, meter, occurred_at, value, properties)
    SELECT $1, e.event_id, e.meter, e.occurred_at, e.value, e.properties::jsonb
    FROM unnest($2::text[], $3::text[], $4::timestamptz[], $5::numeric[], $6::text[])
         WITH ORDINALITY AS e(event_id, meter, occurred_at, value, properties, ord)
    ORDER BY e.occurred_at, e.event_id, e.ord
    ON CONFLICT DO NOTHING
    RETURNING meter, occurred_at, value
)
INSERT INTO rollup_pending
    (tenant_id, meter, bucket, value_sum, event_count, value_min, value_max)
SELECT $1, meter, date_trunc('hour', occurred_at, 'UTC'),
       sum(value), count(*), min(value), max(value)
FROM ins
GROUP BY meter, date_trunc('hour', occurred_at, 'UTC')
RETURNING event_count
"""


def insert_statement(tenant_id: int, events: Sequence[EventIn]) -> tuple[str, list[object]]:
    """The ingest statement and its arguments (also used by scripts/explain_plans.py)."""
    return _INSERT_EVENTS_AND_DELTAS, [
        tenant_id,
        [e.event_id for e in events],
        [e.meter for e in events],
        [e.occurred_at for e in events],
        [e.value for e in events],
        [None if e.properties is None else properties_json(e.properties) for e in events],
    ]


async def insert_events(conn: DbConn, tenant_id: int, events: Sequence[EventIn]) -> int:
    """Insert a batch for one tenant and queue its deltas. Returns how many rows were new.

    Must run inside tenant_txn for the same tenant: RLS checks every row.
    """
    sql, args = insert_statement(tenant_id, events)
    rows = await conn.fetch(sql, *args)
    return sum(row["event_count"] for row in rows)
