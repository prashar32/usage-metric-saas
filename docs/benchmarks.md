# Benchmarks

Measured numbers only. Each section says how to reproduce it. See
[design.md](design.md) section 12 for the measurement plan.

## Environment

| | |
|---|---|
| Machine | Mac17,7, Apple M5 Max (18 cores: 6 performance, 12 efficiency), 64 GB RAM |
| OS | macOS 27.2.1 |
| Docker | Docker Desktop, engine 29.8.2, VM limits: 18 CPUs, 39.1 GiB RAM, 748 GB disk (460 GB free before the seed) |
| Postgres | 17.12 (`postgres:17.12` image), no container CPU or memory limit |
| Postgres settings | as in `docker-compose.yml`: `shared_buffers=1GB`, `effective_cache_size=3GB`, `max_connections=100`, `work_mem=16MB`, `maintenance_work_mem=512MB`, `max_wal_size=8GB`, `checkpoint_completion_target=0.9`, `random_page_cost=1.1`, `shm_size=1g`; from the load test on also `shared_preload_libraries=pg_stat_statements`, `pg_stat_statements.max=10000`; from the stall fix on also `autovacuum_naptime=1s` (scenarios 1-4 ran with the default 60 s) |
| Seed sessions | `synchronous_commit=off`, `work_mem=512MB` (set by the seed itself) |
| App | Python 3.13 image built from this repo, run through `docker compose run` |

The api and worker containers were running but idle during the seed.

## Seed

Run on 2026-12-11 (UTC), from an empty `usage_meter` database (only the
migrations applied):

```sh
docker compose run --rm -v "$PWD:/out" migrate usage-meter seed \
  --events 50000000 --months 12 --tenants 1000 --jobs 4 \
  --keys-out /out/.seed-keys.json --reset
```

(`--reset` cleared the tenants left behind by an earlier run that failed
before loading any events; see the integer overflow fixed in the same commit.)

### Per month

Four months load at a time. Each line is that month's own `INSERT ... SELECT`
time, measured while up to three other months were loading. They started
in order (Jan to Apr first), and each next month started as one finished.
2026-12 is partial: it ends at the seed's "now".

| Month | Rows | Seconds | Rows/s |
|---|---:|---:|---:|
| 2026-01 | 4,494,089 | 20.5 | 219k |
| 2026-02 | 4,059,177 | 19.0 | 214k |
| 2026-03 | 4,494,089 | 20.6 | 218k |
| 2026-04 | 4,349,118 | 20.2 | 215k |
| 2026-05 | 4,494,089 | 19.0 | 237k |
| 2026-06 | 4,349,118 | 20.8 | 209k |
| 2026-07 | 4,494,088 | 21.5 | 209k |
| 2026-08 | 4,494,088 | 21.4 | 210k |
| 2026-09 | 4,349,118 | 15.8 | 275k |
| 2026-10 | 4,494,088 | 15.6 | 288k |
| 2026-11 | 4,349,118 | 14.9 | 292k |
| 2026-12 | 1,579,820 | 7.6 | 208k |

The last three full months were faster, probably because fewer loads were
running in parallel by then. That's an interpretation, not a measurement.

### Totals

| Step | Time |
|---|---:|
| Load 50,000,000 events (4 jobs) | 56.9 s (879k rows/s overall) |
| Build `usage_hourly`: one `INSERT ... SELECT ... GROUP BY`, 17,166,678 rows | 75.9 s |
| `VACUUM ANALYZE events`, `usage_hourly` | 9.0 s |
| Create 1,000 API keys, write the keys file | under 1 s (not timed separately) |
| Total, as reported by the seed | 142.0 s |
| Wall clock including `docker compose run` | 144 s |

### Data shape

| | |
|---|---:|
| Events | 50,000,000 |
| Tenants | 1,000 |
| Largest tenant | 6,679,608 events (13.4%) |
| Top 10 tenants | 39.1% of events |
| Median tenant | 13,331 events |
| Smallest tenant | 6,677 events |
| Events in the future | none |
| `usage_hourly` rows | 17,166,678 (about 2.9 events per hourly bucket on average) |
| `rollup_pending` rows | 0 |
| Event partitions | 15 (2026-01 to 2027-03) |

### Sizes

| Relation | Table | Indexes |
|---|---:|---:|
| `events` (all partitions) | 4.25 GB | 2.31 GB |
| `usage_hourly` | 1.64 GB | 0.82 GB |
| Total | | 9.02 GB |

At this skew, the hourly rollup is about a third of the events table in rows
and in bytes. Most tenants are small and have only a few events per hour, so
rolling up saves less than the 50M/17M ratio suggests. Reads still touch far
fewer rows: tenant 1 has 33,112 buckets for its 6.68M events.

### Correctness

```sh
docker compose run --rm migrate usage-meter verify-rollup --tenant 1
```

The largest tenant (6,679,608 events): `checked 33112 buckets, 0 mismatch(es)`,
5 s wall clock including container start.

## Load test

Run on 2026-12-11 (UTC) against the seeded dataset above, with the compose
stack as configured at the time: 4 uvicorn workers with a pool of 10 each,
one rollup worker with batch size 5000, and pg_stat_statements enabled.

Scenarios 1-4 ran with the default `autovacuum_naptime` (60 s). The fix
(`autovacuum_naptime=1s`, see "Follow-up: rollup queue stall fixed") came
later, so rerunning the commands below now uses 1 s. The mixed-load numbers
with the fix are in "Mixed load after the fix" further down.

### Method

- `scripts/loadtest.py` runs on the host (`uv run`), with 8 load-generator
  processes, each running asyncio with httpx. Keys come from
  `.seed-keys.json`. The load generator and the Docker VM share the same
  machine.
- **Closed loop:** each writer or reader sends one request, waits for the
  answer, then sends the next. So throughput is what the server sustains at
  that concurrency, and latency includes queueing inside the API. This is
  not an open-loop (fixed arrival rate) test. Beyond saturation it shows
  rising latency, not growing backlogs.
- **Writers** pick tenants with the seed's skew. Each batch has 100 (or 1000)
  events: 97% with `occurred_at` in the last hour, 3% between 1 hour and 3
  days late. About 1% of batches are exact retries of the writer's previous
  batch, and they show up as duplicates.
- **Readers** rotate through four shapes, one request each in turn:
  - `big_12m_day`: largest tenant (rank 1), 365 days by day, all meters.
    1,380 rows and 166 KB of JSON per response.
  - `big_24h_hour`: largest tenant, the last 24 hours by hour, one meter.
  - `small_month_total`: one of the 100 smallest tenants, the previous
    calendar month, total.
  - `random_7d_day`: a uniformly random tenant, the last 7 days by day.
- **Window:** each run has a 10 s warmup, then a 60 s measured window. Only
  requests that start after the warmup and finish inside the window count.
  Percentiles use the nearest rank over all recorded samples.
- **Sampling, every second:** `rollup_pending` depth and lag, and the wait
  events of active client backends (`pg_stat_activity`), both over SQL as
  postgres. Also `docker stats` CPU for db, api and worker (100% = one core;
  the VM has 18), and each load-generator process's own CPU.
- **Between runs,** the load test waits for `rollup_pending` to drain, so
  each run starts with an empty queue.
- **The dataset grew during the runs:** ingest scenarios added 65,968,900
  events, so `events` went from 50M to 116M rows. Reads only touch
  `usage_hourly`, which grew from 17.2M to 17.3M rows, so later read runs
  are comparable.

Load-generator CPU never went above 40% of a core per process, so the client
was not the bottleneck.

### Commands

```sh
# Once: pg_stat_statements (new volumes get it from docker/initdb)
docker compose exec db psql -U postgres -d usage_meter -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"
docker compose up -d --build --wait

# Scenario 1: ingest, batch 100, stepping writers
for w in 1 2 4 8 16 32 64; do
  uv run python scripts/loadtest.py --writers $w --readers 0 --batch-size 100 \
    --duration 60 --warmup 10 --processes 8 --label s1-ingest-b100-w$w --out bench-results
done
# Scenario 2: batch 1000 at the scenario 1 saturation concurrency
uv run python scripts/loadtest.py --writers 32 --readers 0 --batch-size 1000 \
  --duration 60 --warmup 10 --processes 8 --label s2-ingest-b1000-w32 --out bench-results
# Scenario 3: reads, stepping readers
for r in 1 2 4 8 16 32 64; do
  uv run python scripts/loadtest.py --writers 0 --readers $r \
    --duration 60 --warmup 10 --processes 8 --label s3-reads-r$r --out bench-results
done
# Scenario 4: mixed, 3 runs (statement stats reset first)
docker compose exec db psql -U postgres -d usage_meter -c "SELECT pg_stat_statements_reset()"
for run in 1 2 3; do
  uv run python scripts/loadtest.py --writers 8 --readers 8 --batch-size 100 \
    --duration 60 --warmup 10 --processes 8 --seed $run --label s4-mixed-w8-r8-run$run --out bench-results
done
# Tables below
uv run python scripts/bench_report.py bench-results
# Correctness after scenario 4 (the load test waits for the queue to drain)
for t in 1 2 3; do docker compose run --rm migrate usage-meter verify-rollup --tenant $t; done
# Plans
uv run python scripts/explain_plans.py
```

The scenario 4 writer count (8) was chosen from scenario 1: 8 writers gave
86.6k events/s, about 70% of the 121k saturation point.

### Results


### Headline: mixed load before the naptime fix (scenario 4, median of 3 runs)

These runs used the default `autovacuum_naptime` (60 s). For the same mix
after the fix, see "Mixed load after the fix (median of 3, ab-nap1-*)".

8 writers (batch 100) and 8 readers. The writers alone reached 86.6k
events/s in scenario 1. With readers competing for the same API and
database, they reach about half of that.

- **Ingest:** 45,783 accepted events/s (462 requests/s), latency p50 14.4 ms,
  p95 28.6 ms, p99 49.4 ms.
- **Reads:** 289 requests/s. p99 by shape: `big_12m_day` 118.9 ms,
  `big_24h_hour` 50.0 ms, `small_month_total` 20.5 ms, `random_7d_day`
  21.5 ms.
- **Errors and timeouts:** 0 in all three runs.
- **Rollup:** max lag 1.0 s, max depth 3,175 in the median run. Run 3
  stalled (below).

### Scenario 1 and 2: ingest

| Writers | Batch | Accepted events/s | Requests/s | p50 ms | p95 ms | p99 ms | Errors | Max lag s | Max depth | CPU % db / api / worker | Load gen max CPU % | Top DB wait |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---|
| 1 | 100 | 24,107 | 243 | 3.6 | 5.0 | 6.1 | 0 | 0.8 | 1,723 | 31 / 34 / 0 | 34 | CPU 73% |
| 2 | 100 | 49,413 | 499 | 3.5 | 4.3 | 5.5 | 0 | 0.5 | 2,549 | 46 / 66 / 0 | 32 | CPU 57% |
| 4 | 100 | 76,370 | 771 | 4.6 | 5.9 | 7.4 | 0 | 0.5 | 4,353 | 93 / 137 / 0 | 28 | CPU 59% |
| 8 | 100 | 86,603 | 874 | 7.8 | 13.2 | 23.6 | 0 | 0.6 | 5,714 | 164 / 210 / 0 | 24 | CPU 54% |
| 16 | 100 | 107,102 | 1,082 | 12.3 | 24.9 | 45.3 | 0 | 0.6 | 7,653 | 244 / 290 / 0 | 35 | CPU 43% |
| 32 | 100 | 121,000 | 1,222 | 24.7 | 43.6 | 73.3 | 0 | 0.6 | 8,034 | 304 / 329 / 0 | 40 | LWLock:WALWrite 57% |
| 64 | 100 | 120,868 | 1,221 | 45.3 | 97.1 | 160.2 | 0 | 0.9 | 9,514 | 370 / 332 / 0 | 33 | LWLock:WALWrite 58% |
| 32 | 1000 | 216,417 | 218 | 128.9 | 271.1 | 408.9 | 0 | 1.3 | 7,384 | 497 / 278 / 0 | 19 | LWLock:WALWrite 34% |

### Scenario 3: reads

| Readers | Total req/s | big_12m_day p50 / p95 / p99 ms | big_24h_hour p50 / p95 / p99 ms | small_month_total p50 / p95 / p99 ms | random_7d_day p50 / p95 / p99 ms | Errors | CPU % db / api | Active DB backends | Load gen max CPU % |
|---:|---:|---|---|---|---|---:|---|---:|---:|
| 1 | 115 | 24.7 / 28.8 / 37.3 | 2.4 / 3.3 / 4.0 | 2.5 / 3.2 / 4.2 | 3.2 / 6.3 / 9.4 | 0 | 63 / 28 | 0.6 | 13 |
| 2 | 247 | 24.6 / 26.3 / 37.2 | 2.2 / 3.1 / 3.5 | 2.1 / 2.9 / 3.2 | 2.8 / 3.8 / 5.4 | 0 | 128 / 55 | 1.3 | 10 |
| 4 | 376 | 29.6 / 43.0 / 53.5 | 3.2 / 5.3 / 8.1 | 3.0 / 5.1 / 7.6 | 3.7 / 6.2 / 9.2 | 0 | 238 / 117 | 2.1 | 11 |
| 8 | 449 | 45.4 / 68.5 / 90.1 | 8.0 / 19.5 / 31.9 | 5.2 / 12.0 / 22.0 | 6.2 / 14.3 / 25.3 | 0 | 353 / 176 | 3.2 | 10 |
| 16 | 610 | 63.8 / 93.8 / 113.9 | 14.3 / 38.5 / 53.0 | 8.7 / 19.9 / 33.7 | 9.6 / 22.0 / 36.7 | 0 | 528 / 260 | 4.2 | 14 |
| 32 | 663 | 94.2 / 159.4 / 191.8 | 28.1 / 87.1 / 119.9 | 19.8 / 70.5 / 107.4 | 23.1 / 82.5 / 121.3 | 0 | 647 / 303 | 4.8 | 15 |
| 64 | 672 | 165.1 / 299.4 / 370.4 | 57.6 / 174.7 / 240.6 | 52.5 / 156.5 / 211.7 | 59.7 / 166.3 / 244.7 | 0 | 701 / 321 | 4.5 | 14 |

### Scenario 4: mixed

| Run | Accepted events/s | Ingest req/s | Ingest p50 / p95 / p99 ms | Read req/s | Errors | Max lag s | Max depth | CPU % db / api / worker |
|---|---:|---:|---|---:|---:|---:|---:|---|
| s4-mixed-w8-r8-run1 (median) | 45,783 | 462 | 14.4 / 28.6 / 49.4 | 289 | 0 | 1.0 | 3,175 | 496 / 258 / 0 |
| s4-mixed-w8-r8-run2 | 47,637 | 481 | 11.4 / 45.7 / 79.7 | 282 | 0 | 0.6 | 3,479 | 452 / 247 / 0 |
| s4-mixed-w8-r8-run3 | 36,370 | 368 | 16.1 / 49.5 / 92.8 | 225 | 0 | 50.4 | 196,419 | 651 / 221 / 0 |

Median run (s4-mixed-w8-r8-run1), per read shape:

| Shape | Req/s | p50 ms | p95 ms | p99 ms | Max ms |
|---|---:|---:|---:|---:|---:|
| big_12m_day | 72.1 | 72.9 | 101.8 | 118.9 | 151.1 |
| big_24h_hour | 72.2 | 11.3 | 32.8 | 50.0 | 87.7 |
| small_month_total | 72.2 | 8.9 | 15.2 | 20.5 | 88.1 |
| random_7d_day | 72.2 | 10.7 | 17.4 | 21.5 | 53.6 |

#### What saturated (scenarios 1 to 3)

- **Ingest, batch 100:** throughput stops rising at 32 writers, at about
  121k events/s (1,222 requests/s). 64 writers give the same throughput with
  twice the latency.
- **Ingest, batch 1000:** 216k events/s at 218 requests/s. That is 1.8x the
  events at 18% of the commits, which points at a per-commit cost (see
  Findings).
- **Reads:** throughput stops rising at 32 readers, at 663 requests/s
  in total.

#### Scenario 4, run 3: a rollup stall (found here, fixed in a follow-up below)

Run 3 reached a rollup lag of 50.4 s and a queue depth of 196,419, and it
had the lowest throughput of the three runs. It recovered without
intervention, and no data was lost (see Correctness).

- **Postgres log:** three fold statements from the worker took 3.5 s, 11.4 s
  and 36.4 s (`log_min_duration_statement`). The worker log has a 55 s gap
  between idle reports, followed by "folded 220417 deltas".
- **Right afterwards,** `rollup_pending` held 2,943 live and 264,875 dead
  tuples (28 MB table, 52 MB indexes). Its last autovacuum finished at
  22:22:41.97, 0.2 s before the 36.4 s fold completed. A 104 s checkpoint
  had just finished and the next was starting.
- **Interpretation (not proven):** autovacuum visits a database at most once
  per `autovacuum_naptime` (60 s by default), whatever the table's
  threshold. Meanwhile the queue churns about 5k deltas per second, so dead
  entries pile up in `rollup_pending_pkey`. The fold's `ORDER BY id LIMIT
  ... FOR UPDATE SKIP LOCKED` scan then wades through them, and checkpoint
  I/O made it worse. With a clean index, the batch selection touches 83
  buffers (see the fold plan below).

### Correctness after scenario 4

After the queue drained, `verify-rollup` for the three most-written tenants:

| Tenant | Load-test events (all scenarios) | Buckets checked | Mismatches | Time |
|---:|---:|---:|---:|---:|
| 1 | 8,678,200 | 33,116 | 0 | 16 s |
| 2 | 4,432,100 | 41,395 | 0 | 7 s |
| 3 | 2,918,700 | 41,395 | 0 | 5 s |

### Where database time goes (pg_stat_statements, scenario 4)

The stats were reset before scenario 4, so they cover its three runs, the
three `verify-rollup` calls, and a few sampler and ad hoc queries.

| Total s | Calls | Mean ms | Share | Statement |
|---:|---:|---:|---:|---|
| 721.3 | 28,214 | 25.57 | 70.0% | usage read, periods, all meters (`big_12m_day` and `random_7d_day`) |
| 115.7 | 63,375 | 1.83 | 11.2% | ingest (events + deltas), query id A |
| 62.4 | 512 | 121.84 | 6.1% | fold |
| 55.0 | 26,469 | 2.08 | 5.3% | ingest, query id B (same text) |
| 30.4 | 14,098 | 2.16 | 3.0% | usage read, total (`small_month_total`) |
| 21.0 | 3 | 6,988.59 | 2.0% | `verify-rollup` |
| 15.4 | 14,099 | 1.09 | 1.5% | usage read, periods, one meter (`big_24h_hour`) |
| 4.2 | 1 | 4,188.07 | 0.4% | ad hoc count of load-test events |
| 1.7 | 11,870 | 0.15 | 0.2% | `auth_lookup_key` (key cache misses) |
| 1.2 | 219 | 5.70 | 0.1% | load-test sampler (queue depth) |

The ingest statement shows up under two query ids with identical text. I
did not track down why. Together they are 89,844 calls at about 1.9 ms each.

The per-request transaction wrapper, from the same view:

| Statement | Calls | Mean ms |
|---|---:|---:|
| `BEGIN` | 146,255 | 0.001 |
| `SELECT set_config('app.tenant_id', $1, true)` | 146,287 | 0.005 |
| `COMMIT` | 146,255 | 0.001 |

pg_stat_statements does not include the commit's WAL flush in `COMMIT`'s
time. That cost shows up as the `IO:WalSync` and `LWLock:WALWrite` waits in
the tables above.

The API-to-Postgres round trip, measured from inside the api container
(5,000 `SELECT 1`s on one connection): p50 0.045 ms, p95 0.054 ms,
p99 0.066 ms.

### Plans on the full dataset

Produced by `scripts/explain_plans.py`, using the app's own SQL text and
arguments. Reads and the ingest run as `meter_app` inside a tenant
transaction; the fold runs as `meter_owner`. Everything is rolled back.

| Statement | Time | Access path | Buffers (hit + read) | Notes |
|---|---:|---|---:|---|
| `big_12m_day` (tenant 1) | 29.3 ms | Index Scan `usage_hourly_pkey` (tenant + bucket range); Bitmap on `rollup_pending` index | 278 + 710 | 33,116 rows aggregated into 1,380. Most of the time is `date_trunc` and HashAggregate over 33k rows; the index scan itself is 8 ms. |
| `big_24h_hour` (tenant 1, one meter) | 0.11 ms | Index Scan `usage_hourly_pkey` (tenant + meter + bucket range) | 29 + 1 | 25 rows. |
| `small_month_total` (tenant 1000) | 0.96 ms | Index Scan `usage_hourly_pkey` | 2 + 61 | 61 buffers for one month of a small tenant. |
| `random_7d_day` (tenant 501) | 1.81 ms | Index Scan `usage_hourly_pkey` | 132 + 143 | |
| Ingest, 1000 events (tenant 1) | 16.9 ms | Sort, then Insert with ON CONFLICT DO NOTHING; HashAggregate into 8 deltas | 8,919 + 1,216 | About 10 buffers per inserted row: heap plus the primary key. |
| Fold, 5000 deltas | 44.5 ms | Index Scan `rollup_pending_pkey` (83 buffers) with LockRows; Delete by id; Sort + GroupAggregate; Insert with ON CONFLICT DO UPDATE (all 5000 conflicts) | 65,374 + 852 | The upsert into `usage_hourly` is 32 ms of the total. |

- **No sequential scans.** No statement uses parallel workers.
- **RLS:** in every read, the policy is a one-time filter
  (`current_setting('app.tenant_id')::bigint = tenant`).
- **Partition pruning does not apply:** reads never touch `events`, and the
  ingest routes each row to its month's partition (all to `events_y2026m12`
  here).
- **Heap blocks:** the seed wrote `usage_hourly` in key order, so a tenant's
  rows are physically together. The largest tenant's 33,116 hourly rows sit
  in under 1,000 buffers. Rows the worker adds over time are written hour by
  hour across all tenants, so new data will not be clustered like this.

<details>
<summary>Full plans</summary>

### Read: big_12m_day

tenant 1 (rank 1, 6,679,608 seeded events), from 2025-12-11 22:00 to 2026-12-11 23:00 UTC, granularity day, meters all

```
Sort  (cost=18255.71..18264.36 rows=3459 width=125) (actual time=29.031..29.076 rows=1380 loops=1)
  Sort Key: usage_hourly.meter, (date_trunc('day'::text, usage_hourly.bucket, 'UTC'::text))
  Sort Method: quicksort  Memory: 159kB
  Buffers: shared hit=278 read=710
  I/O Timings: shared read=3.883
  ->  HashAggregate  (cost=17983.21..18052.39 rows=3459 width=125) (actual time=28.045..28.379 rows=1380 loops=1)
        Group Key: usage_hourly.meter, date_trunc('day'::text, usage_hourly.bucket, 'UTC'::text)
        Batches: 1  Memory Usage: 1137kB
        Buffers: shared hit=272 read=710
        I/O Timings: shared read=3.883
        ->  Result  (cost=0.56..17464.40 rows=34587 width=47) (actual time=0.135..21.772 rows=33116 loops=1)
              Buffers: shared hit=272 read=710
              I/O Timings: shared read=3.883
              ->  Append  (cost=0.56..17032.07 rows=34587 width=47) (actual time=0.070..12.922 rows=33116 loops=1)
                    Buffers: shared hit=272 read=710
                    I/O Timings: shared read=3.883
                    ->  Result  (cost=0.56..16856.77 rows=34586 width=47) (actual time=0.069..11.065 rows=33116 loops=1)
                          One-Time Filter: ((current_setting('app.tenant_id'::text))::bigint = '1'::bigint)
                          Buffers: shared hit=271 read=710
                          I/O Timings: shared read=3.883
                          ->  Index Scan using usage_hourly_pkey on usage_hourly  (cost=0.56..16856.77 rows=34586 width=47) (actual time=0.065..8.224 rows=33116 loops=1)
                                Index Cond: ((tenant_id = '1'::bigint) AND (bucket >= '2025-12-11 22:00:00+00'::timestamp with time zone) AND (bucket < '2026-12-11 23:00:00+00'::timestamp with time zone))
                                Buffers: shared hit=271 read=710
                                I/O Timings: shared read=3.883
                    ->  Result  (cost=1.25..2.37 rows=1 width=47) (actual time=0.020..0.020 rows=0 loops=1)
                          One-Time Filter: ((current_setting('app.tenant_id'::text))::bigint = '1'::bigint)
                          Buffers: shared hit=1
                          ->  Bitmap Heap Scan on rollup_pending  (cost=1.25..2.37 rows=1 width=47) (actual time=0.016..0.017 rows=0 loops=1)
                                Recheck Cond: ((tenant_id = '1'::bigint) AND (bucket >= '2025-12-11 22:00:00+00'::timestamp with time zone) AND (bucket < '2026-12-11 23:00:00+00'::timestamp with time zone))
                                Buffers: shared hit=1
                                ->  Bitmap Index Scan on rollup_pending_tenant_meter_bucket_idx  (cost=0.00..1.24 rows=1 width=0) (actual time=0.012..0.012 rows=0 loops=1)
                                      Index Cond: ((tenant_id = '1'::bigint) AND (bucket >= '2025-12-11 22:00:00+00'::timestamp with time zone) AND (bucket < '2026-12-11 23:00:00+00'::timestamp with time zone))
                                      Buffers: shared hit=1
Planning:
  Buffers: shared hit=228 read=3
  I/O Timings: shared read=0.025
Planning Time: 0.513 ms
Execution Time: 29.305 ms
```

### Read: big_24h_hour

tenant 1 (rank 1, 6,679,608 seeded events), from 2026-12-10 22:00 to 2026-12-11 23:00 UTC, granularity hour, meters ['storage_gb_hours']

```
GroupAggregate  (cost=19.63..20.68 rows=28 width=125) (actual time=0.066..0.077 rows=25 loops=1)
  Group Key: usage_hourly.meter, (date_trunc('hour'::text, usage_hourly.bucket, 'UTC'::text))
  Buffers: shared hit=29 read=1
  I/O Timings: shared read=0.006
  ->  Sort  (cost=19.63..19.70 rows=28 width=47) (actual time=0.061..0.062 rows=25 loops=1)
        Sort Key: usage_hourly.meter, (date_trunc('hour'::text, usage_hourly.bucket, 'UTC'::text))
        Sort Method: quicksort  Memory: 27kB
        Buffers: shared hit=29 read=1
        I/O Timings: shared read=0.006
        ->  Result  (cost=0.56..18.95 rows=28 width=47) (actual time=0.023..0.054 rows=25 loops=1)
              Buffers: shared hit=29 read=1
              I/O Timings: shared read=0.006
              ->  Append  (cost=0.56..18.60 rows=28 width=47) (actual time=0.021..0.046 rows=25 loops=1)
                    Buffers: shared hit=29 read=1
                    I/O Timings: shared read=0.006
                    ->  Result  (cost=0.56..16.09 rows=27 width=47) (actual time=0.021..0.042 rows=25 loops=1)
                          One-Time Filter: ((current_setting('app.tenant_id'::text))::bigint = '1'::bigint)
                          Buffers: shared hit=28 read=1
                          I/O Timings: shared read=0.006
                          ->  Index Scan using usage_hourly_pkey on usage_hourly  (cost=0.56..16.09 rows=27 width=47) (actual time=0.019..0.037 rows=25 loops=1)
                                Index Cond: ((tenant_id = '1'::bigint) AND (meter = ANY ('{storage_gb_hours}'::text[])) AND (bucket >= '2026-12-10 22:00:00+00'::timestamp with time zone) AND (bucket < '2026-12-11 23:00:00+00'::timestamp with time zone))
                                Buffers: shared hit=28 read=1
                                I/O Timings: shared read=0.006
                    ->  Result  (cost=0.12..2.37 rows=1 width=47) (actual time=0.002..0.002 rows=0 loops=1)
                          One-Time Filter: ((current_setting('app.tenant_id'::text))::bigint = '1'::bigint)
                          Buffers: shared hit=1
                          ->  Index Scan using rollup_pending_tenant_meter_bucket_idx on rollup_pending  (cost=0.12..2.37 rows=1 width=47) (actual time=0.002..0.002 rows=0 loops=1)
                                Index Cond: ((tenant_id = '1'::bigint) AND (meter = ANY ('{storage_gb_hours}'::text[])) AND (bucket >= '2026-12-10 22:00:00+00'::timestamp with time zone) AND (bucket < '2026-12-11 23:00:00+00'::timestamp with time zone))
                                Buffers: shared hit=1
Planning Time: 0.134 ms
Execution Time: 0.106 ms
```

### Read: small_month_total

tenant 1000 (rank 1000, 6,677 seeded events), from 2026-11-01 00:00 to 2026-12-01 00:00 UTC, granularity total, meters all

```
Sort  (cost=950.99..951.49 rows=200 width=117) (actual time=0.938..0.939 rows=5 loops=1)
  Sort Key: "*SELECT* 1".meter
  Sort Method: quicksort  Memory: 25kB
  Buffers: shared hit=2 read=61
  I/O Timings: shared read=0.468
  ->  HashAggregate  (cost=939.85..943.35 rows=200 width=117) (actual time=0.930..0.932 rows=5 loops=1)
        Group Key: "*SELECT* 1".meter
        Batches: 1  Memory Usage: 40kB
        Buffers: shared hit=2 read=61
        I/O Timings: shared read=0.468
        ->  Append  (cost=0.56..924.56 rows=1223 width=39) (actual time=0.150..0.836 rows=581 loops=1)
              Buffers: shared hit=2 read=61
              I/O Timings: shared read=0.468
              ->  Subquery Scan on "*SELECT* 1"  (cost=0.56..916.09 rows=1222 width=39) (actual time=0.149..0.800 rows=581 loops=1)
                    Buffers: shared hit=1 read=61
                    I/O Timings: shared read=0.468
                    ->  Result  (cost=0.56..903.87 rows=1222 width=47) (actual time=0.149..0.759 rows=581 loops=1)
                          One-Time Filter: ((current_setting('app.tenant_id'::text))::bigint = '1000'::bigint)
                          Buffers: shared hit=1 read=61
                          I/O Timings: shared read=0.468
                          ->  Index Scan using usage_hourly_pkey on usage_hourly  (cost=0.56..903.87 rows=1222 width=39) (actual time=0.147..0.706 rows=581 loops=1)
                                Index Cond: ((tenant_id = '1000'::bigint) AND (bucket >= '2026-11-01 00:00:00+00'::timestamp with time zone) AND (bucket < '2026-12-01 00:00:00+00'::timestamp with time zone))
                                Buffers: shared hit=1 read=61
                                I/O Timings: shared read=0.468
              ->  Subquery Scan on "*SELECT* 2"  (cost=0.12..2.36 rows=1 width=39) (actual time=0.003..0.003 rows=0 loops=1)
                    Buffers: shared hit=1
                    ->  Result  (cost=0.12..2.35 rows=1 width=47) (actual time=0.003..0.003 rows=0 loops=1)
                          One-Time Filter: ((current_setting('app.tenant_id'::text))::bigint = '1000'::bigint)
                          Buffers: shared hit=1
                          ->  Index Scan using rollup_pending_tenant_meter_bucket_idx on rollup_pending  (cost=0.12..2.35 rows=1 width=39) (actual time=0.002..0.002 rows=0 loops=1)
                                Index Cond: ((tenant_id = '1000'::bigint) AND (bucket >= '2026-11-01 00:00:00+00'::timestamp with time zone) AND (bucket < '2026-12-01 00:00:00+00'::timestamp with time zone))
                                Buffers: shared hit=1
Planning Time: 0.077 ms
Execution Time: 0.957 ms
```

### Read: random_7d_day

tenant 501 (rank 501, 13,331 seeded events), from 2026-12-04 22:00 to 2026-12-11 23:00 UTC, granularity day, meters all

```
Sort  (cost=482.05..482.55 rows=200 width=125) (actual time=1.785..1.787 rows=24 loops=1)
  Sort Key: usage_hourly.meter, (date_trunc('day'::text, usage_hourly.bucket, 'UTC'::text))
  Sort Method: quicksort  Memory: 26kB
  Buffers: shared hit=132 read=143 dirtied=3
  I/O Timings: shared read=0.989
  ->  HashAggregate  (cost=470.40..474.40 rows=200 width=125) (actual time=1.769..1.776 rows=24 loops=1)
        Group Key: usage_hourly.meter, date_trunc('day'::text, usage_hourly.bucket, 'UTC'::text)
        Batches: 1  Memory Usage: 48kB
        Buffers: shared hit=132 read=143 dirtied=3
        I/O Timings: shared read=0.989
        ->  Result  (cost=0.56..465.41 rows=333 width=47) (actual time=0.314..1.682 rows=361 loops=1)
              Buffers: shared hit=132 read=143 dirtied=3
              I/O Timings: shared read=0.989
              ->  Append  (cost=0.56..461.25 rows=333 width=47) (actual time=0.311..1.574 rows=361 loops=1)
                    Buffers: shared hit=132 read=143 dirtied=3
                    I/O Timings: shared read=0.989
                    ->  Result  (cost=0.56..457.23 rows=332 width=47) (actual time=0.311..1.550 rows=361 loops=1)
                          One-Time Filter: ((current_setting('app.tenant_id'::text))::bigint = '501'::bigint)
                          Buffers: shared hit=131 read=143 dirtied=3
                          I/O Timings: shared read=0.989
                          ->  Index Scan using usage_hourly_pkey on usage_hourly  (cost=0.56..457.23 rows=332 width=47) (actual time=0.309..1.511 rows=361 loops=1)
                                Index Cond: ((tenant_id = '501'::bigint) AND (bucket >= '2026-12-04 22:00:00+00'::timestamp with time zone) AND (bucket < '2026-12-11 23:00:00+00'::timestamp with time zone))
                                Buffers: shared hit=131 read=143 dirtied=3
                                I/O Timings: shared read=0.989
                    ->  Result  (cost=0.12..2.35 rows=1 width=47) (actual time=0.003..0.003 rows=0 loops=1)
                          One-Time Filter: ((current_setting('app.tenant_id'::text))::bigint = '501'::bigint)
                          Buffers: shared hit=1
                          ->  Index Scan using rollup_pending_tenant_meter_bucket_idx on rollup_pending  (cost=0.12..2.35 rows=1 width=47) (actual time=0.002..0.002 rows=0 loops=1)
                                Index Cond: ((tenant_id = '501'::bigint) AND (bucket >= '2026-12-04 22:00:00+00'::timestamp with time zone) AND (bucket < '2026-12-11 23:00:00+00'::timestamp with time zone))
                                Buffers: shared hit=1
Planning Time: 0.084 ms
Execution Time: 1.806 ms
```

### Ingest: 1000 events

tenant 1, occurred_at within the last hour, as meter_app. Rolled back.

```
Insert on rollup_pending  (cost=117.34..121.34 rows=200 width=168) (actual time=16.724..16.744 rows=8 loops=1)
  Buffers: shared hit=8919 read=1216 dirtied=977 written=20
  I/O Timings: shared read=9.029 write=0.165
  CTE ins
    ->  Insert on events  (cost=64.84..79.84 rows=1000 width=152) (actual time=0.703..15.718 rows=1000 loops=1)
          Conflict Resolution: NOTHING
          Tuples Inserted: 1000
          Conflicting Tuples: 0
          Buffers: shared hit=8880 read=1210 dirtied=975 written=20
          I/O Timings: shared read=8.939 write=0.165
          ->  Subquery Scan on "*SELECT*_1"  (cost=64.84..79.84 rows=1000 width=152) (actual time=0.396..0.628 rows=1000 loops=1)
                Buffers: shared hit=3
                ->  Sort  (cost=64.84..67.34 rows=1000 width=152) (actual time=0.395..0.499 rows=1000 loops=1)
                      Sort Key: e.occurred_at, e.event_id, e.ord
                      Sort Method: quicksort  Memory: 91kB
                      Buffers: shared hit=3
                      ->  Function Scan on e  (cost=0.01..15.01 rows=1000 width=152) (actual time=0.142..0.250 rows=1000 loops=1)
  ->  Subquery Scan on "*SELECT*"  (cost=37.50..41.50 rows=200 width=168) (actual time=16.650..16.657 rows=8 loops=1)
        Buffers: shared hit=8893 read=1214 dirtied=976 written=20
        I/O Timings: shared read=9.021 write=0.165
        ->  HashAggregate  (cost=37.50..40.50 rows=200 width=152) (actual time=16.528..16.533 rows=8 loops=1)
              Group Key: ins.meter, date_trunc('hour'::text, ins.occurred_at, 'UTC'::text)
              Batches: 1  Memory Usage: 40kB
              Buffers: shared hit=8880 read=1210 dirtied=975 written=20
              I/O Timings: shared read=8.939 write=0.165
              ->  CTE Scan on ins  (cost=0.00..22.50 rows=1000 width=72) (actual time=0.708..16.222 rows=1000 loops=1)
                    Buffers: shared hit=8880 read=1210 dirtied=975 written=20
                    I/O Timings: shared read=8.939 write=0.165
Planning:
  Buffers: shared hit=17 read=1
  I/O Timings: shared read=0.009
Planning Time: 0.103 ms
Execution Time: 16.911 ms
```

### Fold: 5000 deltas

as meter_owner; 5000 deltas queued on random existing buckets from the last 24 hours (so every upsert takes the conflict path), then folded in the same transaction. Rolled back.

```
Result  (cost=3552.22..3552.23 rows=1 width=16) (actual time=44.176..44.181 rows=1 loops=1)
  Buffers: shared hit=65374 read=852 dirtied=1816 written=4
  I/O Timings: shared read=3.562 write=0.062
  CTE batch
    ->  Limit  (cost=0.25..3548.48 rows=1 width=14) (actual time=0.010..2.012 rows=5000 loops=1)
          Buffers: shared hit=5083
          ->  LockRows  (cost=0.25..3548.48 rows=1 width=14) (actual time=0.009..1.741 rows=5000 loops=1)
                Buffers: shared hit=5083
                ->  Index Scan using rollup_pending_pkey on rollup_pending  (cost=0.25..3548.47 rows=1 width=14) (actual time=0.007..0.507 rows=5000 loops=1)
                      Buffers: shared hit=83
  CTE drained
    ->  Delete on rollup_pending p  (cost=1.36..3.60 rows=1 width=38) (actual time=0.028..9.959 rows=5000 loops=1)
          Buffers: shared hit=30083
          ->  Nested Loop  (cost=1.36..3.60 rows=1 width=38) (actual time=0.022..8.026 rows=5000 loops=1)
                Buffers: shared hit=20083
                ->  CTE Scan on batch b  (cost=0.00..0.02 rows=1 width=40) (actual time=0.017..3.070 rows=5000 loops=1)
                      Buffers: shared hit=5083
                ->  Bitmap Heap Scan on rollup_pending p  (cost=1.36..2.47 rows=1 width=14) (actual time=0.001..0.001 rows=1 loops=5000)
                      Recheck Cond: (id = b.id)
                      Heap Blocks: exact=5000
                      Buffers: shared hit=15000
                      ->  Bitmap Index Scan on rollup_pending_pkey  (cost=0.00..1.36 rows=1 width=0) (actual time=0.000..0.000 rows=1 loops=5000)
                            Index Cond: (id = b.id)
                            Buffers: shared hit=10000
  CTE upserted
    ->  Insert on usage_hourly u  (cost=0.03..0.07 rows=1 width=160) (actual time=1.384..31.997 rows=5000 loops=1)
          Conflict Resolution: UPDATE
          Conflict Arbiter Indexes: usage_hourly_pkey
          Tuples Inserted: 0
          Conflicting Tuples: 5000
          Buffers: shared hit=35291 read=852 dirtied=1816 written=4
          I/O Timings: shared read=3.562 write=0.062
          ->  Subquery Scan on "*SELECT*"  (cost=0.03..0.07 rows=1 width=160) (actual time=1.360..4.506 rows=5000 loops=1)
                Buffers: shared hit=9
                ->  GroupAggregate  (cost=0.03..0.07 rows=1 width=176) (actual time=1.359..3.960 rows=5000 loops=1)
                      Group Key: drained.tenant_id, drained.meter, drained.bucket
                      Buffers: shared hit=9
                      ->  Sort  (cost=0.03..0.04 rows=1 width=152) (actual time=1.353..1.771 rows=5000 loops=1)
                            Sort Key: drained.tenant_id, drained.meter, drained.bucket
                            Sort Method: quicksort  Memory: 591kB
                            Buffers: shared hit=9
                            ->  CTE Scan on drained  (cost=0.00..0.02 rows=1 width=152) (actual time=0.000..0.216 rows=5000 loops=1)
  InitPlan 4
    ->  Aggregate  (cost=0.02..0.03 rows=1 width=8) (actual time=11.255..11.256 rows=1 loops=1)
          Buffers: shared hit=30083
          ->  CTE Scan on drained drained_1  (cost=0.00..0.02 rows=1 width=0) (actual time=0.030..11.033 rows=5000 loops=1)
                Buffers: shared hit=30083
  InitPlan 5
    ->  Aggregate  (cost=0.02..0.03 rows=1 width=8) (actual time=32.918..32.918 rows=1 loops=1)
          Buffers: shared hit=35291 read=852 dirtied=1816 written=4
          I/O Timings: shared read=3.562 write=0.062
          ->  CTE Scan on upserted  (cost=0.00..0.02 rows=1 width=0) (actual time=1.384..32.682 rows=5000 loops=1)
                Buffers: shared hit=35291 read=852 dirtied=1816 written=4
                I/O Timings: shared read=3.562 write=0.062
Planning:
  Buffers: shared hit=85
Planning Time: 0.228 ms
Execution Time: 44.481 ms
```


</details>

## Follow-up: rollup queue stall fixed

Found in scenario 4 run 3 above, explained there, fixed by setting
`autovacuum_naptime=1s` in `docker-compose.yml`. Run on 2026-12-11 (UTC), on
the dataset as the load tests left it: 116M events at the start, 123M after
the first after-fix set, and 149,459,000 after the A/B runs (counted).

### Before and after

Every run is the scenario 4 mix (8 writers, 8 readers, batch 100, 60 s after
a 10 s warmup). `--fold-stats` resets pg_stat_statements at the start of the
measured window and reports the fold's timings for that window.
"Max dead tuples" is `n_dead_tup` of `rollup_pending`, sampled every second.

| Set | naptime | Run | Accepted events/s | Max fold ms | Max lag s | Max depth | Max dead tuples |
|---|---|---|---:|---:|---:|---:|---:|
| Original scenario 4 | 60 s | 1 | 45,783 | 36,421 for all 3 runs together | 1.0 | 3,175 | not sampled |
| | 60 s | 2 | 47,637 | | 0.6 | 3,479 | not sampled |
| | 60 s | 3 | 36,370 | | **50.4** | **196,419** | 264,875 (right after the run) |
| Controlled A/B | 60 s | warm-up | 47,737 | **8,388** | **11.1** | **52,658** | 353,234 |
| | 60 s | 1 | 45,360 | 34.8 | 0.8 | 3,092 | 667,312 |
| | 60 s | 2 | 46,025 | 42.9 | 0.6 | 3,176 | 292,871 |
| | 60 s | 3 | 47,403 | 45.6 | 0.6 | 3,011 | 291,020 |
| | 1 s | warm-up | 44,553 | 38.1 | 1.0 | 2,449 | 46,117 |
| | 1 s | 1 | 52,158 | 41.1 | 1.0 | 2,611 | 27,993 |
| | 1 s | 2 | 42,138 | 38.8 | 1.2 | 2,309 | 33,242 |
| | 1 s | 3 | 46,005 | 27.4 | 1.0 | 2,678 | 34,156 |
| First after-fix set (cold start) | 1 s | 1 | 30,383 | 375.2 | 7.7 | 2,867 | 51,385 |
| | 1 s | 2 | 42,385 | 52.8 | 1.0 | 3,331 | 45,453 |
| | 1 s | 3 | 28,397 | 44.8 | 0.6 | 3,059 | 32,814 |

The "Max fold ms" for the original runs comes from pg_stat_statements over
all three runs, so it can't be split by run.

- **The stall reproduced at 60 s:** in the controlled A/B, the 60 s warm-up
  run stalled (an 8.4 s fold, 11.1 s lag, a 52.7k queue). At 60 s, dead
  tuples in the queue reach 290k-670k between autovacuum visits.
- **At 1 s it did not reproduce:** dead tuples stay at 28k-51k and the fold
  never took longer than 375 ms, in 7 runs.
- **The fix costs no throughput:** in the controlled A/B, the median is
  46,025 events/s at 60 s and 46,005 events/s at 1 s. Each A/B phase started with a Postgres
  restart and a discarded warm-up run, on the same data.
- **About the first after-fix set:** it ran right after a restart, with a
  cold cache (19% of waits were `IO:DataFileRead`). Its 7.7 s max lag in run
  1 was not the fold, which took at most 375 ms. The lag is measured from
  `created_at`, which is set at the start of the ingest transaction, and one
  ingest request took 4.9 s in that run.
- **Throughput varies by up to about 20% between identical runs on this
  laptop** (28k to 52k events/s for the same configuration). Smaller
  differences are noise.

### Mixed load after the fix (median of 3, ab-nap1-*)

| Run | Accepted events/s | Ingest req/s | Ingest p50 / p95 / p99 ms | Read req/s | big_12m_day p50 / p95 / p99 ms | big_24h_hour p50 / p95 / p99 ms | small_month_total p50 / p95 / p99 ms | random_7d_day p50 / p95 / p99 ms | Max lag s | Max depth | Errors |
|---|---:|---:|---|---:|---|---|---|---|---:|---:|---:|
| ab-nap1-run1 | 52,158 | 527 | 10.3 / 41.6 / 75.4 | 277 | 74.5 / 101.2 / 117.6 | 15.2 / 34.2 / 49.5 | 9.6 / 13.9 / 16.9 | 10.7 / 15.5 / 18.8 | 1.0 | 2,611 | 0 |
| ab-nap1-run2 | 42,138 | 425 | 14.7 / 30.7 / 90.7 | 331 | 64.7 / 85.8 / 98.5 | 9.8 / 24.4 / 37.1 | 7.6 / 13.4 / 17.8 | 9.2 / 14.8 / 18.8 | 1.2 | 2,309 | 0 |
| ab-nap1-run3 (median) | 46,005 | 465 | 13.3 / 32.8 / 67.6 | 337 | 63.2 / 82.2 / 94.9 | 9.8 / 20.6 / 33.6 | 8.0 / 13.6 / 18.6 | 9.3 / 14.6 / 19.0 | 1.0 | 2,678 | 0 |

The median run (`ab-nap1-run3`), in short: 46,005 accepted events/s with
ingest p99 67.6 ms, 337 reads/s alongside with a 12-month read p99 of
94.9 ms, max rollup lag 1.0 s, 0 errors. That's the same 8 writers and 8
readers as the original scenario 4, with `autovacuum_naptime=1s`, a Postgres
restart and a discarded warm-up run first. The whole set is the "1 s" rows of
the A/B table above.

### Read ceiling with more API processes

Reads only, 64 readers, same day and data. The only difference is
`API_WORKERS` (each worker has a pool of 10).

| API workers | Read req/s | `big_12m_day` p50 / p99 ms | Other shapes p50 ms | CPU % db / api | Active DB backends |
|---:|---:|---|---|---|---:|
| 4 | 649 | 167.1 / 610.0 | 55-62 | 882 / 314 | 6.5 |
| 8 | 736 | 178.9 / 400.7 | 38-46 | 796 / 368 | 7.7 |

Twice the API processes gave 13% more reads. With 8 workers the API used 368%
of a possible 800%, and the database 796% of 1,800%: neither is pegged. The
earlier conclusion that reads are limited by the API was only partly right.
See Finding 2.

```sh
# naptime A/B: a temporary copy of docker-compose.yml with --autovacuum_naptime=60s
sed 's/--autovacuum_naptime=1s/--autovacuum_naptime=60s/' docker-compose.yml > /tmp/compose-nap60.yml
docker compose -f /tmp/compose-nap60.yml --project-directory . up -d --wait db
for label in warm ab-nap60-run1 ab-nap60-run2 ab-nap60-run3; do
  uv run python scripts/loadtest.py --writers 8 --readers 8 --batch-size 100 --duration 60 \
    --warmup 10 --processes 8 --fold-stats --label $label --out bench-results
done
docker compose up -d --wait db   # back to naptime=1s; repeat the loop with ab-nap1-*
# API workers
API_WORKERS=8 docker compose up -d --wait api
uv run python scripts/loadtest.py --writers 0 --readers 64 --duration 60 --warmup 10 \
  --processes 8 --label api8-reads-r64 --out bench-results
docker compose up -d --wait api
```

## Findings

1. **Ingest saturates first on commit WAL flushing, with the API close
   behind.**
   - **Ceiling:** about 121k events/s at batch 100 (1,222 commits/s),
     reached at 32 concurrent writers.
   - **Where the queue forms:** from 16 to 32 to 64 writers, active database
     backends went from 3.6 to 6.8 to 13.2, and the share of their samples
     waiting on `LWLock:WALWrite` went from 26% to 57% to 58%. Over the same
     steps, API CPU stayed flat at 329-332% of its 400% ceiling. Extra
     concurrency was waiting inside Postgres for WAL flushes.
   - **Batching confirms it:** batch 1000 made 1.8x the events (216k/s)
     with 18% of the commits.
   - **The API is the next limit,** at about 83% of the CPU its 4 uvicorn
     processes can use.
   - **Caveat:** commit flushes go through Docker Desktop's VM disk.
     Absolute numbers on a server with a real disk will differ.
2. **Reads saturate at 650-740 requests/s, and more API processes barely
   help.**
   - **Ceiling:** 663 requests/s for the four-shape mix with 4 API
     processes, reached at 32 readers (672 at 64).
   - **The API looked like the limit at first:** with 4 workers it ran at
     303-321% of 400%, while active database backends stayed flat at 4.5-4.8.
   - **Doubling the workers gave only 13% more** (649 to 736 requests/s), and
     neither container was pegged: API 368% of 800%, database 796% of 1,800%
     (see the follow-up above).
   - **The better explanation is total CPU on the machine.** The database
     spends about 29 ms of CPU per 12-month read, which is about 5 cores at
     these rates. On top of that come the API's serialization (1,380 rows,
     166 KB of JSON per 12-month read), Docker Desktop's networking, and the
     load generator. This laptop has 6 performance and 12 efficiency cores.
     That is an inference: per-core utilization was not sampled.
   - **What would raise the read ceiling:** reducing the database cost of
     long reads, for example with a daily rollup.
3. **The 4 round trips per request do not matter yet.**
   - **Database time:** `BEGIN` + `set_config` + `COMMIT` take 0.007 ms
     together.
   - **Network:** three extra round trips at the measured 0.045 ms p50 add
     about 0.14 ms. That's about 4% of the 3.6 ms p50 ingest at low load,
     next to 1.8-2.1 ms for the ingest statement itself.
   - **What does matter:** the commit's WAL flush, which every request pays
     however many round trips it makes.
4. **Read latency follows how much data a request aggregates, not how big
   the tenant is.**
   - **Largest tenant, 12 months by day:** 24.7 ms p50 unloaded, 72.9 ms
     p50 and 118.9 ms p99 in the mixed run.
   - **The same tenant over 24 hours by hour:** 2.4 ms unloaded and
     11.3 ms p50 mixed, as fast as a small tenant's month total (2.5 ms and
     8.9 ms).
   - **Database cost:** the 12-month read aggregates 33k hourly rows and
     takes 29 ms of database time, against 0.1-1.8 ms for the other shapes.
     It is 70% of database time in the mixed runs.
   - **What would help:** a daily rollup, or computing the day buckets
     without a per-row `date_trunc`. Not built.
5. **The rollup worker keeps up once autovacuum visits often enough.**
   - **Normally:** max lag stayed at or under 1.3 s at every load, including
     121k and 216k events/s, with depth under 10k.
   - **Found:** with the default `autovacuum_naptime` (60 s), dead tuples in
     `rollup_pending` reached 290k-670k between autovacuum visits. That
     caused stalls of up to 50 s, with folds of up to 36 s.
   - **Fixed:** `autovacuum_naptime=1s` keeps dead tuples at 28k-51k and the
     fold under 375 ms, at no measurable throughput cost (see the follow-up
     above).
   - **Still true:** the queue depends on vacuum keeping up. The structural
     fix is a rotating or partitioned queue cleared with `TRUNCATE`.
