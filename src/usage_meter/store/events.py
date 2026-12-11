"""SQL for the events table."""

from __future__ import annotations

from collections.abc import Sequence

from usage_meter.db import DbConn
from usage_meter.schemas import EventIn, properties_json

# One statement, one round trip for the data. ORDER BY gives every batch the
# same lock order, so overlapping batches cannot deadlock; ord makes the first
# occurrence win when one batch repeats an identity. DO NOTHING skips
# duplicates, both against stored rows and within the batch.
_INSERT_EVENTS = """
WITH ins AS (
    INSERT INTO events (tenant_id, event_id, meter, occurred_at, value, properties)
    SELECT $1, e.event_id, e.meter, e.occurred_at, e.value, e.properties::jsonb
    FROM unnest($2::text[], $3::text[], $4::timestamptz[], $5::numeric[], $6::text[])
         WITH ORDINALITY AS e(event_id, meter, occurred_at, value, properties, ord)
    ORDER BY e.occurred_at, e.event_id, e.ord
    ON CONFLICT DO NOTHING
    RETURNING 1
)
SELECT count(*) FROM ins
"""


async def insert_events(conn: DbConn, tenant_id: int, events: Sequence[EventIn]) -> int:
    """Insert a batch for one tenant. Returns how many rows were new.

    Must run inside tenant_txn for the same tenant: RLS checks every row.
    """
    accepted: int = await conn.fetchval(
        _INSERT_EVENTS,
        tenant_id,
        [e.event_id for e in events],
        [e.meter for e in events],
        [e.occurred_at for e in events],
        [e.value for e in events],
        [None if e.properties is None else properties_json(e.properties) for e in events],
    )
    return accepted
