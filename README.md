# usage-meter

A usage-metering service for multi-tenant SaaS products. Tenants send usage
events over HTTP; each tenant can query only its own usage, by hour, day,
month or in total. Python 3.13, FastAPI, asyncpg and PostgreSQL 17.

The design and its tradeoffs are in [docs/design.md](docs/design.md). Every
number below comes from [docs/benchmarks.md](docs/benchmarks.md), with the
commands to reproduce it.

## Quickstart

Requires Docker with Compose v2.24 or later.

```sh
docker compose up -d --wait
```

This builds the image and starts Postgres, runs the migrations (a one-shot
`migrate` service), then starts the API on `127.0.0.1:8000` and the rollup
worker. No `.env` file is needed; `.env.example` lists what you can change.

Create a tenant and an API key. The key is printed once and cannot be shown
again:

```sh
TENANT=$(docker compose run --rm -T migrate usage-meter create-tenant acme)
KEY=$(docker compose run --rm -T migrate usage-meter create-key --tenant "$TENANT" --scopes ingest,read)
```

Send events. Up to 1000 per request and 1 MB per body (the body limit wins:
1000 events with 2 KB of properties each would not fit); `occurred_at` must
carry a timezone offset and fall within the last 35 days. Retrying the same
batch is safe:

```sh
NOW=$(date -u +%Y-%m-%dT%H:%M:%SZ)
curl -s -X POST http://127.0.0.1:8000/v1/events \
  -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -d "{\"events\": [
        {\"event_id\": \"req-1\", \"meter\": \"api_calls\", \"occurred_at\": \"$NOW\", \"value\": \"1\"},
        {\"event_id\": \"req-2\", \"meter\": \"api_calls\", \"occurred_at\": \"$NOW\", \"value\": \"2.5\"}]}"
# {"accepted":2,"duplicates":0}
```

Query usage. `from` and `to` must be whole UTC hours, at most 400 days apart.
Results include events the worker has not folded yet, so they are exact as
soon as ingest returns. Only `[from, to)` is counted: with `day` or `month`,
a first or last period that `from`/`to` cuts into is partial, and its
`period_start` is still the start of that UTC day or month:

```sh
YEAR=$(date -u +%Y)
curl -s -G http://127.0.0.1:8000/v1/usage -H "Authorization: Bearer $KEY" \
  --data-urlencode "from=$YEAR-01-01T00:00:00Z" \
  --data-urlencode "to=$((YEAR + 1))-01-01T00:00:00Z" \
  --data-urlencode "granularity=day"
# {"from":...,"to":...,"granularity":"day","data":[{"meter":"api_calls",
#   "period_start":"...T00:00:00Z","sum":"3.5","count":2,"min":"1","max":"2.5"}]}
```

`/docs` has the OpenAPI schema. Other admin commands: `revoke-key KEY_ID`,
`verify-rollup [--tenant ID]`. To start over: `docker compose down -v`
(deletes all data; the initdb scripts that create the roles run only on an
empty volume).

## Seeding 50M events and running the load test

```sh
# 142.0 s and 9.02 GB of tables and indexes here. On machines with less
# memory use --jobs 2: each job can use up to 512 MB of sort memory.
docker compose run --rm -v "$PWD:/out" migrate usage-meter seed \
  --events 50000000 --months 12 --tenants 1000 --jobs 4 \
  --keys-out /out/.seed-keys.json

# Load test from the host: closed loop, keys from .seed-keys.json.
uv sync
uv run python scripts/loadtest.py --writers 8 --readers 8 --batch-size 100 \
  --duration 60 --warmup 10 --processes 8 --label mixed --out bench-results
uv run python scripts/bench_report.py bench-results   # markdown tables
uv run python scripts/explain_plans.py                # plans of the hot statements
```

The scenario ladders behind the numbers below are listed in
[docs/benchmarks.md](docs/benchmarks.md#commands).

## Key decisions

Each is argued in the [decision log](docs/design.md#14-decision-log).

- **PK `(tenant_id, occurred_at, event_id)`, `occurred_at` required:** Postgres
  needs the partition key in every unique constraint; a client retry resends
  the same timestamp, so `ON CONFLICT DO NOTHING` makes writes idempotent.
- **Monthly range partitions on `occurred_at` and a 35-day acceptance window:**
  queries and retention follow event time; the window guarantees the target
  partition exists and bounds how late a month can change.
- **Delta queue + worker fold + one-statement merged read:** ingest appends
  per-hour deltas with no unique key (no hot-row contention); the worker folds
  them exactly once; reads merge rollup and pending deltas in one snapshot,
  so they are exact and current.
- **RLS as a second isolation layer, two roles:** the API runs as `meter_app`
  under fail-closed policies; migrations, worker and seed run as `meter_owner`.
- **SHA-256 API keys and a bounded cache:** keys are random, so a slow hash
  adds latency, not safety; the per-process cache holds key rows (never
  verdicts), 60 s / 5 s TTLs, capped at 10k entries.
- **Plain numbered SQL migrations:** partition, RLS and grant DDL is SQL anyway;
  a 200-line runner with checksums and an advisory lock is easy to review.

## Numbers we measured

| | Result |
|---|---|
| Mixed load after the naptime fix (8 writers, 8 readers; median of 3) | 46,005 events/s accepted, ingest p99 67.6 ms; 337 reads/s alongside, 12-month read p99 94.9 ms; 0 errors; max rollup lag 1.0 s |
| Ingest saturation, batch 100 | 121,000 events/s (1,222 requests/s) at 32 writers; p99 73.3 ms |
| Ingest saturation, batch 1000 | 216,417 events/s (218 requests/s) at 32 writers; p99 408.9 ms |
| Read saturation (4-shape mix) | 663 requests/s at 32 readers (scenario 3, 4 API workers) |
| Reads vs API workers | 649 -> 736 requests/s at 64 readers with 4 -> 8 API workers (+13%) |
| Seed: 50M events, 1,000 tenants, 12 months | 142.0 s (load 56.9 s, hourly rollup 75.9 s, vacuum 9.0 s) |
| Size at 50M events | events 4.25 GB + 2.31 GB indexes; usage_hourly 1.64 GB + 0.82 GB |
| Correctness after load | `verify-rollup`: 0 mismatches for the 3 most-written tenants |

Environment: Apple M5 Max laptop, Docker Desktop VM with 18 CPUs and
39.1 GiB, Postgres 17.12 with the settings in `docker-compose.yml`, 4 uvicorn
workers. The mixed-load row is after the `autovacuum_naptime=1s` fix; the
saturation rows were measured before it (default 60 s).

Caveats:

- Commits flush WAL through Docker Desktop's VM disk; a server disk differs.
- The load generator ran on the same machine (it never went above 40% of a
  core per process, so it was not the bottleneck, but it shares the CPUs).
- Closed loop: fixed concurrency, so overload shows as latency, not backlog.
- The dataset grew during the runs: 116M events by the end of the scenarios,
  149,459,000 after the follow-up runs. Reads touch only the hourly rollup
  (17M rows).
- The seeded history is written in key order, so a tenant's rollup rows are
  clustered on disk; data folded over time will not be.

## How we know it is fast and correct

- **Load test** with per-second sampling of queue lag, wait events and CPU per
  container, plus `pg_stat_statements` for where database time goes.
- **EXPLAIN (ANALYZE, BUFFERS)** of every hot statement on the full dataset:
  index scans only, no sequential scans, RLS reduced to a one-time filter.
- **`verify-rollup`** compares the rollup with raw events in one snapshot;
  run after load on the busiest tenants.
- **Tests that fail without their fix** (each checked by removing the fix):
  - parallel overlapping ingest batches deadlock without the `ORDER BY`;
  - the fold fails ("cannot affect row a second time") without its `GROUP BY`;
  - the read-invariant test (merged read equals raw events, checked 50+
    times under concurrent ingest and folds) fails if the read skips pending
    deltas;
  - the session-leak test fails if the tenant setting is session-level
    instead of transaction-local.
- 160+ tests against real Postgres, including tenant isolation allowlists.

## What breaks first at 10x

Ranked by what the benchmarks showed:

1. **Commit/WAL flush ceiling on one primary.** Ingest at batch 100 stops at
   1,222 commits/s waiting on `WALWrite`. Mitigations: bigger batches (batch
   1000 gave 1.8x), `commit_delay`, a log such as Kafka in front with bulk
   loads, then sharding by tenant.
2. **The rollup queue depends on vacuum.** It needed `autovacuum_naptime=1s`
   to stay healthy at ~5k deltas/s. Next step: partitioned or rotating queue
   tables cleared with `TRUNCATE` instead of `DELETE`.
3. **Long reads scale with hourly rows.** A tenant's 12-month read aggregates
   33k rows (29 ms of database time, 70% of all database time under mixed
   load). Daily or monthly rollups, and partitioning `usage_hourly`.
4. **Machine CPU for reads, then connections.** Doubling API processes gave
   +13% reads with neither container pegged; the likely limit is total CPU,
   dominated by ~29 ms of database CPU per 12-month read. Cut that cost
   first (item 3); scaling API processes out then needs more connections,
   so PgBouncer in transaction mode (with asyncpg's statement cache off).
5. **Storage and retention.** Events take 4.25 GB + 2.31 GB indexes per 50M,
   so about 65 GB at 10x; partition drops are manual today.
6. **Hot tenants.** One tenant can take most of the capacity; per-tenant rate
   limits.

## With more time

From the [future work](docs/design.md#13-future-work) list: local-time days
(15-minute buckets), strict dedup independent of `occurred_at`, distinct
counts and group-by on properties, daily rollups, `rebuild-rollup` and a
retention command, corrections and billing-period finalization, an HTTP admin
API, rate limits, metrics, and tenant deletion and export.

## Development

```sh
uv sync
docker compose up -d db                     # the database tests need it
uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest
```

Database tests create a throwaway database per run and never touch the dev
data; they skip with a message if Postgres is not reachable.

## License

MIT. See [LICENSE](LICENSE).
