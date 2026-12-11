"""Closed-loop load test for usage-meter.

Run on the host against the compose stack, with keys from
`usage-meter seed --keys-out`:

    uv run python scripts/loadtest.py --writers 16 --readers 0 --batch-size 100 \\
        --duration 60 --warmup 10 --label ingest-b100-w16 --out bench-results

Closed loop: each writer and reader sends one request, waits for the answer,
then sends the next. Throughput is what the server sustains at that
concurrency; latency includes time queued inside the API.

- Writers pick tenants with the seed's skew (weight = the tenant's seeded
  event count). occurred_at is within the last hour for most events and up
  to 3 days late for a few percent. About 1% of batches are exact retries of
  the writer's previous batch.
- Readers rotate through four shapes: the largest tenant over 12 months by
  day (all meters), the largest tenant over the last 24 h by hour (one
  meter), a small tenant's previous calendar month total, and a random
  tenant's last 7 days by day.
- Work is spread over --processes OS processes, each running asyncio, so the
  load generator itself does not become the bottleneck. Each process reports
  its own CPU use over the measured window.
- Only requests that start after the warmup and finish inside the measured
  window count. Percentiles come from all recorded samples (sorted lists,
  nearest rank), never from averaged percentiles.
- The main process samples, every second: rollup_pending depth and lag and
  the wait events of active backends (via --pg-dsn), and `docker stats` CPU
  for the db, api and worker containers.
"""

from __future__ import annotations

import argparse
import asyncio
import bisect
import json
import math
import multiprocessing as mp
import os
import random
import secrets
import statistics
import subprocess
import threading
import time
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from itertools import accumulate
from pathlib import Path
from typing import Any

import asyncpg
import httpx

READ_SHAPES = ("big_12m_day", "big_24h_hour", "small_month_total", "random_7d_day")
CONTAINERS = {
    "db": "usage-meter-db-1",
    "api": "usage-meter-api-1",
    "worker": "usage-meter-worker-1",
}
SMALL_TENANT_RANKS = 100  # "small" = one of the 100 lowest-ranked tenants
ERROR_BACKOFF_SECONDS = 0.05  # after a connection error, so a down server is not spun on


@dataclass(frozen=True)
class Config:
    base_url: str
    writers: int
    readers: int
    batch_size: int
    duration: float
    warmup: float
    late_fraction: float
    retry_fraction: float
    timeout: float
    seed: int
    run_tag: str


# --- request shapes ----------------------------------------------------------------------


def _hour(now: datetime) -> datetime:
    return now.replace(minute=0, second=0, microsecond=0)


def _iso(when: datetime) -> str:
    return when.astimezone(UTC).isoformat().replace("+00:00", "Z")


def read_params(shape: str, now: datetime, tenant: dict[str, Any]) -> dict[str, Any]:
    """Query parameters for one read shape. Also used by scripts/explain_plans.py."""
    hour = _hour(now)
    if shape == "big_12m_day":
        return {
            "from": hour - timedelta(days=365),
            "to": hour + timedelta(hours=1),
            "granularity": "day",
            "meter": None,
        }
    if shape == "big_24h_hour":
        return {
            "from": hour - timedelta(hours=24),
            "to": hour + timedelta(hours=1),
            "granularity": "hour",
            "meter": tenant["meters"][0],
        }
    if shape == "small_month_total":
        this_month = hour.replace(day=1, hour=0)
        previous = (this_month - timedelta(days=1)).replace(day=1)
        return {"from": previous, "to": this_month, "granularity": "total", "meter": None}
    if shape == "random_7d_day":
        return {
            "from": hour - timedelta(days=7),
            "to": hour + timedelta(hours=1),
            "granularity": "day",
            "meter": None,
        }
    raise ValueError(shape)


def shape_tenant(shape: str, tenants: list[dict[str, Any]], rng: random.Random) -> dict[str, Any]:
    """tenants is sorted largest first."""
    if shape in ("big_12m_day", "big_24h_hour"):
        return tenants[0]
    if shape == "small_month_total":
        return rng.choice(tenants[-SMALL_TENANT_RANKS:])
    return rng.choice(tenants)


# --- one load-generating process ---------------------------------------------------------------


class Recorder:
    def __init__(self, measure_start: float, measure_end: float) -> None:
        self.measure_start = measure_start
        self.measure_end = measure_end
        self.latencies: dict[str, list[float]] = defaultdict(list)
        self.errors: dict[str, Counter[str]] = defaultdict(Counter)
        self.accepted = 0
        self.duplicates = 0
        self.events_sent = 0
        self.retries_sent = 0

    def counts(self, started: float, finished: float) -> bool:
        return started >= self.measure_start and finished <= self.measure_end


async def _writer(
    index: int,
    cfg: Config,
    proc: int,
    tenants: list[dict[str, Any]],
    cumulative: list[float],
    client: httpx.AsyncClient,
    rec: Recorder,
) -> None:
    rng = random.Random(cfg.seed * 1_000_003 + proc * 1_009 + index)
    total_weight = cumulative[-1]
    previous: tuple[str, bytes, int] | None = None
    counter = 0
    while time.time() < rec.measure_end:
        retry = previous is not None and rng.random() < cfg.retry_fraction
        if retry and previous is not None:
            key, body, n = previous
        else:
            tenant = tenants[bisect.bisect_right(cumulative, rng.random() * total_weight)]
            now = datetime.now(UTC)
            events = []
            for _ in range(cfg.batch_size):
                counter += 1
                late = rng.random() < cfg.late_fraction
                offset = rng.uniform(3600, 3 * 86400) if late else rng.uniform(0, 3600)
                events.append(
                    {
                        "event_id": f"lt{cfg.run_tag}-{proc}-{index}-{counter}",
                        "meter": rng.choice(tenant["meters"]),
                        "occurred_at": _iso(now - timedelta(seconds=offset)),
                        "value": f"{rng.randint(1, 10_000) / 100:.2f}",
                    }
                )
            key, body, n = tenant["key"], json.dumps({"events": events}).encode(), cfg.batch_size
        started = time.time()
        try:
            response = await client.post(
                "/v1/events",
                content=body,
                headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
            )
        except httpx.TimeoutException:
            if rec.counts(started, time.time()):
                rec.errors["ingest"]["timeout"] += 1
            continue
        except httpx.HTTPError as exc:
            if rec.counts(started, time.time()):
                rec.errors["ingest"][type(exc).__name__] += 1
            await asyncio.sleep(ERROR_BACKOFF_SECONDS)
            continue
        finished = time.time()
        if rec.counts(started, finished):
            if response.status_code == 200:
                result = response.json()
                rec.latencies["ingest"].append((finished - started) * 1000)
                rec.accepted += result["accepted"]
                rec.duplicates += result["duplicates"]
                rec.events_sent += n
                rec.retries_sent += retry
            else:
                rec.errors["ingest"][str(response.status_code)] += 1
        previous = (key, body, n)


async def _reader(
    index: int,
    cfg: Config,
    proc: int,
    tenants: list[dict[str, Any]],
    client: httpx.AsyncClient,
    rec: Recorder,
) -> None:
    rng = random.Random(cfg.seed * 2_000_003 + proc * 1_013 + index)
    turn = rng.randrange(len(READ_SHAPES))
    while time.time() < rec.measure_end:
        shape = READ_SHAPES[turn % len(READ_SHAPES)]
        turn += 1
        tenant = shape_tenant(shape, tenants, rng)
        params = read_params(shape, datetime.now(UTC), tenant)
        query = [
            ("from", _iso(params["from"])),
            ("to", _iso(params["to"])),
            ("granularity", params["granularity"]),
        ]
        if params["meter"]:
            query.append(("meter", params["meter"]))
        started = time.time()
        try:
            response = await client.get(
                "/v1/usage", params=query, headers={"Authorization": f"Bearer {tenant['key']}"}
            )
        except httpx.TimeoutException:
            if rec.counts(started, time.time()):
                rec.errors[shape]["timeout"] += 1
            continue
        except httpx.HTTPError as exc:
            if rec.counts(started, time.time()):
                rec.errors[shape][type(exc).__name__] += 1
            await asyncio.sleep(ERROR_BACKOFF_SECONDS)
            continue
        finished = time.time()
        if rec.counts(started, finished):
            if response.status_code == 200:
                rec.latencies[shape].append((finished - started) * 1000)
            else:
                rec.errors[shape][str(response.status_code)] += 1


async def _run_process(
    proc: int,
    writers: int,
    readers: int,
    cfg: Config,
    tenants: list[dict[str, Any]],
    start_at: float,
) -> dict[str, Any]:
    measure_start = start_at + cfg.warmup
    rec = Recorder(measure_start, measure_start + cfg.duration)
    cumulative = list(accumulate(t["events"] for t in tenants))
    concurrency = max(1, writers + readers)
    limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)
    async with httpx.AsyncClient(
        base_url=cfg.base_url, limits=limits, timeout=cfg.timeout
    ) as client:
        await asyncio.sleep(max(0.0, start_at - time.time()))
        cpu: dict[str, float] = {}

        async def cpu_meter() -> None:
            await asyncio.sleep(max(0.0, rec.measure_start - time.time()))
            cpu["start"] = time.process_time()
            await asyncio.sleep(max(0.0, rec.measure_end - time.time()))
            cpu["end"] = time.process_time()

        await asyncio.gather(
            cpu_meter(),
            *(_writer(i, cfg, proc, tenants, cumulative, client, rec) for i in range(writers)),
            *(_reader(i, cfg, proc, tenants, client, rec) for i in range(readers)),
        )
    return {
        "proc": proc,
        "writers": writers,
        "readers": readers,
        "cpu_percent": 100 * (cpu["end"] - cpu["start"]) / cfg.duration,
        "latencies": dict(rec.latencies),
        "errors": {k: dict(v) for k, v in rec.errors.items()},
        "accepted": rec.accepted,
        "duplicates": rec.duplicates,
        "events_sent": rec.events_sent,
        "retries_sent": rec.retries_sent,
    }


def _process_main(
    proc: int,
    writers: int,
    readers: int,
    cfg: Config,
    tenants: list[dict[str, Any]],
    start_at: float,
    results: Any,
) -> None:
    results.put(asyncio.run(_run_process(proc, writers, readers, cfg, tenants, start_at)))


# --- sampling in the main process --------------------------------------------------------------


class DockerStats:
    """Streams `docker stats` and keeps (time, container, cpu%) samples."""

    def __init__(self) -> None:
        self.samples: list[tuple[float, str, float]] = []
        self._proc = subprocess.Popen(
            ["docker", "stats", "--format", "{{json .}}", *CONTAINERS.values()],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        self._thread = threading.Thread(target=self._read, daemon=True)
        self._thread.start()

    def _read(self) -> None:
        if self._proc.stdout is None:
            return
        for line in self._proc.stdout:
            # Each line is wrapped in terminal escape codes, even on a pipe.
            start, end = line.find("{"), line.rfind("}")
            if start < 0 or end < start:
                continue
            try:
                row = json.loads(line[start : end + 1])
                self.samples.append((time.time(), row["Name"], float(row["CPUPerc"].rstrip("%"))))
            except (ValueError, KeyError):
                continue

    def stop(self) -> None:
        self._proc.terminate()
        self._proc.wait(timeout=5)


_FOLD_STATS = """
SELECT coalesce(sum(calls), 0) AS calls,
       coalesce(sum(total_exec_time) / nullif(sum(calls), 0), 0) AS mean_ms,
       coalesce(max(max_exec_time), 0) AS max_ms
FROM pg_stat_statements
WHERE toplevel AND query LIKE 'WITH batch AS%'
"""


async def _sample_db(
    dsn: str, until: float, fold_stats_from: float | None
) -> tuple[list[dict[str, Any]], dict[str, float] | None]:
    """Per-second samples; with fold_stats_from, also the fold's timing from then on.

    Fold timing resets pg_stat_statements when the measured window starts
    (needs a superuser DSN), so it covers exactly that window.
    """
    samples = []
    fold: dict[str, float] | None = None
    conn = await asyncpg.connect(dsn)
    try:
        while time.time() < until:
            tick = time.time()
            if fold_stats_from is not None and fold is None and tick >= fold_stats_from:
                await conn.execute("SELECT pg_stat_statements_reset()")
                fold = {}
            queue = await conn.fetchrow(
                "SELECT count(*) AS depth,"
                " coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8 AS lag"
                " FROM rollup_pending"
            )
            waits = await conn.fetch(
                "SELECT coalesce(wait_event_type || ':' || wait_event, 'CPU') AS wait,"
                " count(*) AS n"
                " FROM pg_stat_activity"
                " WHERE datname = current_database() AND state = 'active'"
                "   AND backend_type = 'client backend' AND pid <> pg_backend_pid()"
                " GROUP BY 1"
            )
            dead = await conn.fetchval(
                "SELECT n_dead_tup FROM pg_stat_user_tables WHERE relname = 'rollup_pending'"
            )
            samples.append(
                {
                    "t": tick,
                    "depth": queue["depth"],
                    "lag": queue["lag"],
                    "dead": dead or 0,
                    "waits": {r["wait"]: r["n"] for r in waits},
                }
            )
            await asyncio.sleep(max(0.0, 1.0 - (time.time() - tick)))
        if fold is not None:
            row = await conn.fetchrow(_FOLD_STATS)
            fold = {
                "calls": int(row["calls"]),
                "mean_ms": float(row["mean_ms"]),
                "max_ms": float(row["max_ms"]),
            }
    finally:
        await conn.close()
    return samples, fold


async def wait_for_drain(dsn: str, limit_s: float) -> float:
    conn = await asyncpg.connect(dsn)
    started = time.time()
    try:
        while time.time() - started < limit_s:
            if await conn.fetchval("SELECT count(*) FROM rollup_pending") == 0:
                return time.time() - started
            await asyncio.sleep(1)
    finally:
        await conn.close()
    raise SystemExit(f"rollup_pending did not drain within {limit_s:.0f} s")


# --- reporting -----------------------------------------------------------------------------------


def percentile(sorted_values: list[float], p: float) -> float:
    if not sorted_values:
        return math.nan
    return sorted_values[max(0, math.ceil(p / 100 * len(sorted_values)) - 1)]


def latency_summary(values: list[float], duration: float) -> dict[str, float]:
    ordered = sorted(values)
    return {
        "requests": len(ordered),
        "rps": len(ordered) / duration,
        "p50": percentile(ordered, 50),
        "p95": percentile(ordered, 95),
        "p99": percentile(ordered, 99),
        "max": ordered[-1] if ordered else math.nan,
    }


def summarize(
    cfg: Config,
    label: str,
    processes: list[dict[str, Any]],
    db_samples: list[dict[str, Any]],
    docker_samples: list[tuple[float, str, float]],
    measure_start: float,
    measure_end: float,
    fold: dict[str, float] | None = None,
) -> dict[str, Any]:
    latencies: dict[str, list[float]] = defaultdict(list)
    errors: dict[str, Counter[str]] = defaultdict(Counter)
    for p in processes:
        for name, values in p["latencies"].items():
            latencies[name].extend(values)
        for name, counts in p["errors"].items():
            errors[name].update(counts)
    in_window = [s for s in db_samples if measure_start <= s["t"] <= measure_end]
    wait_totals: Counter[str] = Counter()
    for s in in_window:
        wait_totals.update(s["waits"])
    busy = sum(wait_totals.values())
    cpu: dict[str, dict[str, float]] = {}
    for role, name in CONTAINERS.items():
        values = [
            c for t, n, c in docker_samples if n == name and measure_start <= t <= measure_end
        ]
        cpu[role] = {
            "mean": statistics.fmean(values) if values else math.nan,
            "max": max(values) if values else math.nan,
            "samples": len(values),
        }
    ingest = latency_summary(latencies.get("ingest", []), cfg.duration)
    ingest.update(
        {
            "accepted": sum(p["accepted"] for p in processes),
            "accepted_per_s": sum(p["accepted"] for p in processes) / cfg.duration,
            "duplicates": sum(p["duplicates"] for p in processes),
            "retries_sent": sum(p["retries_sent"] for p in processes),
            "errors": dict(errors.get("ingest", {})),
        }
    )
    return {
        "label": label,
        "config": asdict(cfg),
        "processes": len(processes),
        "ingest": ingest,
        "reads": {
            shape: {
                **latency_summary(latencies.get(shape, []), cfg.duration),
                "errors": dict(errors.get(shape, {})),
            }
            for shape in READ_SHAPES
        },
        "rollup": {
            "max_depth": max((s["depth"] for s in in_window), default=0),
            "max_lag_s": max((s["lag"] for s in in_window), default=0.0),
            "end_depth": in_window[-1]["depth"] if in_window else 0,
            "max_dead_tuples": max((s["dead"] for s in in_window), default=0),
            "fold": fold,
        },
        "cpu": cpu,
        "loadgen_cpu_percent": [round(p["cpu_percent"], 1) for p in processes],
        "db_active_waits": {
            wait: round(100 * n / busy, 1) for wait, n in wait_totals.most_common(8)
        }
        if busy
        else {},
        "db_active_backends_mean": busy / len(in_window) if in_window else 0.0,
    }


def print_summary(s: dict[str, Any]) -> None:
    c = s["config"]
    print(
        f"\n== {s['label']}: writers={c['writers']} readers={c['readers']} "
        f"batch={c['batch_size']} duration={c['duration']:.0f}s warmup={c['warmup']:.0f}s "
        f"processes={s['processes']}"
    )
    i = s["ingest"]
    if c["writers"]:
        print(
            f"ingest: {i['accepted_per_s']:,.0f} accepted events/s, {i['rps']:,.1f} req/s, "
            f"p50 {i['p50']:.1f} ms, p95 {i['p95']:.1f} ms, p99 {i['p99']:.1f} ms, "
            f"max {i['max']:.1f} ms, duplicates {i['duplicates']} "
            f"(retries sent {i['retries_sent']}), errors {i['errors'] or 0}"
        )
    for shape, r in s["reads"].items():
        if r["requests"] or r["errors"]:
            print(
                f"read {shape}: {r['rps']:,.1f} req/s, p50 {r['p50']:.1f} ms, "
                f"p95 {r['p95']:.1f} ms, p99 {r['p99']:.1f} ms, max {r['max']:.1f} ms, "
                f"errors {r['errors'] or 0}"
            )
    ro = s["rollup"]
    print(
        f"rollup: max depth {ro['max_depth']:,}, max lag {ro['max_lag_s']:.1f} s, "
        f"depth at end {ro['end_depth']:,}, rollup_pending dead tuples max "
        f"{ro['max_dead_tuples']:,}"
        + (
            f"; fold calls {ro['fold']['calls']:,}, mean {ro['fold']['mean_ms']:.1f} ms, "
            f"max {ro['fold']['max_ms']:.1f} ms"
            if ro["fold"]
            else ""
        )
    )
    print(
        "cpu %: "
        + ", ".join(
            f"{role} mean {v['mean']:.0f} max {v['max']:.0f}" for role, v in s["cpu"].items()
        )
        + f"; loadgen per process {s['loadgen_cpu_percent']}"
    )
    print(
        f"db active backends (mean) {s['db_active_backends_mean']:.1f}, "
        f"waits {s['db_active_waits']}"
    )


# --- main ----------------------------------------------------------------------------------------


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--keys", type=Path, default=Path(".seed-keys.json"))
    parser.add_argument(
        "--pg-dsn",
        default=os.environ.get(
            "LOADTEST_PG_DSN", "postgresql://postgres:postgres_dev@localhost:5432/usage_meter"
        ),
    )
    parser.add_argument("--writers", type=int, default=0)
    parser.add_argument("--readers", type=int, default=0)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--duration", type=float, default=60)
    parser.add_argument("--warmup", type=float, default=10)
    parser.add_argument("--processes", type=int, default=4)
    parser.add_argument("--late-fraction", type=float, default=0.03)
    parser.add_argument("--retry-fraction", type=float, default=0.01)
    parser.add_argument("--timeout", type=float, default=30)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument(
        "--drain-timeout",
        type=float,
        default=300,
        help="wait for rollup_pending to empty before starting (0: do not wait)",
    )
    parser.add_argument(
        "--fold-stats",
        action="store_true",
        help="reset pg_stat_statements at the window start and report fold timing (superuser)",
    )
    parser.add_argument("--label", default="run")
    parser.add_argument("--out", type=Path, help="directory for the JSON summary")
    args = parser.parse_args()
    if args.writers + args.readers < 1:
        parser.error("need at least one writer or reader")

    tenants = sorted(json.loads(args.keys.read_text())["tenants"], key=lambda t: t["rank"])
    cfg = Config(
        base_url=args.base_url,
        writers=args.writers,
        readers=args.readers,
        batch_size=args.batch_size,
        duration=args.duration,
        warmup=args.warmup,
        late_fraction=args.late_fraction,
        retry_fraction=args.retry_fraction,
        timeout=args.timeout,
        seed=args.seed,
        run_tag=secrets.token_hex(3),
    )
    if args.drain_timeout > 0:
        waited = asyncio.run(wait_for_drain(args.pg_dsn, args.drain_timeout))
        print(f"rollup_pending empty after {waited:.0f} s")

    processes = max(1, min(args.processes, args.writers + args.readers))
    start_at = time.time() + 2.0
    measure_start, measure_end = start_at + cfg.warmup, start_at + cfg.warmup + cfg.duration
    results: Any = mp.get_context("spawn").Queue()
    workers = []
    for proc in range(processes):
        writers = len(range(proc, args.writers, processes))
        readers = len(range(proc, args.readers, processes))
        worker = mp.get_context("spawn").Process(
            target=_process_main, args=(proc, writers, readers, cfg, tenants, start_at, results)
        )
        worker.start()
        workers.append(worker)

    docker = DockerStats()
    db_samples, fold = asyncio.run(
        _sample_db(args.pg_dsn, measure_end + 1, measure_start if args.fold_stats else None)
    )
    outputs = [results.get(timeout=cfg.timeout + 60) for _ in workers]
    for worker in workers:
        worker.join()
    docker.stop()

    summary = summarize(
        cfg, args.label, outputs, db_samples, docker.samples, measure_start, measure_end, fold
    )
    print_summary(summary)
    if args.out:
        args.out.mkdir(parents=True, exist_ok=True)
        path = args.out / f"{args.label}.json"
        path.write_text(json.dumps(summary, indent=1, default=str) + "\n")
        print(f"wrote {path}")


if __name__ == "__main__":
    main()
