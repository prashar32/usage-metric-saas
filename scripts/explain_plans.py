"""EXPLAIN (ANALYZE, BUFFERS) for the hot statements, using the app's own SQL.

    uv run python scripts/explain_plans.py > plans.txt

- The four read shapes from scripts/loadtest.py, as meter_app inside a tenant
  transaction (the same SQL text and arguments as GET /v1/usage).
- One ingest of 1000 events for the largest tenant, as meter_app in a tenant
  transaction (the same statement as POST /v1/events). Rolled back.
- One fold of 5000 deltas, as meter_owner (the worker's role): 5000 deltas on
  recent existing buckets are queued and folded in one transaction, then
  rolled back.

Nothing is left behind: every statement runs in a transaction that is rolled
back. DSNs come from APP_DATABASE_URL and OWNER_DATABASE_URL (Settings).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import asyncpg
from loadtest import READ_SHAPES, read_params

from usage_meter.config import get_settings
from usage_meter.schemas import EventIn
from usage_meter.store.events import insert_statement
from usage_meter.store.rollup import FOLD_SQL
from usage_meter.store.usage import usage_statement

EXPLAIN = "EXPLAIN (ANALYZE, BUFFERS) "


async def explain_in_rolled_back_txn(
    conn: asyncpg.Connection, sql: str, args: list[Any], tenant_id: int | None = None
) -> str:
    tx = conn.transaction()
    await tx.start()
    try:
        if tenant_id is not None:
            await conn.execute("SELECT set_config('app.tenant_id', $1, true)", str(tenant_id))
        rows = await conn.fetch(EXPLAIN + sql, *args)
    finally:
        await tx.rollback()
    return "\n".join(row[0] for row in rows)


def section(title: str, detail: str, plan: str) -> None:
    print(f"### {title}\n\n{detail}\n\n```\n{plan}\n```\n")


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--keys", type=Path, default=Path(".seed-keys.json"))
    args = parser.parse_args()

    tenants = sorted(json.loads(args.keys.read_text())["tenants"], key=lambda t: t["rank"])
    largest, middle, smallest = tenants[0], tenants[len(tenants) // 2], tenants[-1]
    picks = {
        "big_12m_day": largest,
        "big_24h_hour": largest,
        "small_month_total": smallest,
        "random_7d_day": middle,  # loadtest picks a random tenant; a median one here
    }
    settings = get_settings()
    now = datetime.now(UTC)

    app = await asyncpg.connect(settings.app_database_url.get_secret_value())
    owner = await asyncpg.connect(settings.owner_database_url.get_secret_value())
    try:
        for shape in READ_SHAPES:
            tenant = picks[shape]
            p = read_params(shape, now, tenant)
            meters = [p["meter"]] if p["meter"] else None
            sql, sql_args = usage_statement(
                tenant["tenant_id"], p["from"], p["to"], p["granularity"], meters
            )
            plan = await explain_in_rolled_back_txn(app, sql, sql_args, tenant["tenant_id"])
            section(
                f"Read: {shape}",
                f"tenant {tenant['tenant_id']} (rank {tenant['rank']}, "
                f"{tenant['events']:,} seeded events), from {p['from']:%Y-%m-%d %H:%M} to "
                f"{p['to']:%Y-%m-%d %H:%M} UTC, granularity {p['granularity']}, "
                f"meters {meters or 'all'}",
                plan,
            )

        rng = random.Random(7)
        events = [
            EventIn(
                event_id=f"explain-{i}",
                meter=rng.choice(largest["meters"]),
                occurred_at=now - timedelta(seconds=rng.uniform(0, 3600)),
                value=Decimal(rng.randint(1, 10_000)) / 100,
            )
            for i in range(1000)
        ]
        sql, sql_args = insert_statement(largest["tenant_id"], events)
        plan = await explain_in_rolled_back_txn(app, sql, sql_args, largest["tenant_id"])
        section(
            "Ingest: 1000 events",
            f"tenant {largest['tenant_id']}, occurred_at within the last hour, as meter_app. "
            "Rolled back.",
            plan,
        )

        tx = owner.transaction()
        await tx.start()
        try:
            queued = await owner.execute(
                "INSERT INTO rollup_pending"
                " (tenant_id, meter, bucket, value_sum, event_count, value_min, value_max)"
                " SELECT tenant_id, meter, bucket, 1, 1, 1, 1 FROM ("
                "   SELECT tenant_id, meter, bucket FROM usage_hourly"
                "   WHERE bucket >= date_trunc('hour', now()) - interval '24 hours'"
                "   ORDER BY random() LIMIT 5000) AS recent"
            )
            rows = await owner.fetch(EXPLAIN + FOLD_SQL, 5000)
        finally:
            await tx.rollback()
        section(
            "Fold: 5000 deltas",
            f"as meter_owner; {queued.split()[-1]} deltas queued on random existing buckets "
            "from the last 24 hours (so every upsert takes the conflict path), then folded "
            "in the same transaction. Rolled back.",
            "\n".join(row[0] for row in rows),
        )
    finally:
        await app.close()
        await owner.close()


if __name__ == "__main__":
    asyncio.run(main())
