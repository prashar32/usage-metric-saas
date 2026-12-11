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
| Postgres settings | as in `docker-compose.yml`: `shared_buffers=1GB`, `effective_cache_size=3GB`, `max_connections=100`, `work_mem=16MB`, `maintenance_work_mem=512MB`, `max_wal_size=8GB`, `checkpoint_completion_target=0.9`, `random_page_cost=1.1`, `shm_size=1g` |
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
