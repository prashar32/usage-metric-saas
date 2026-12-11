"""Render markdown tables from scripts/loadtest.py JSON summaries.

    uv run python scripts/bench_report.py bench-results

Groups runs by label prefix: s1-* (ingest ladder), s2-* (large batches),
s3-* (read ladder), s4-* (mixed). For s4 the median run is chosen by accepted
events/s.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

SHAPES = ("big_12m_day", "big_24h_hour", "small_month_total", "random_7d_day")


def load(directory: Path) -> list[dict[str, Any]]:
    return [json.loads(p.read_text()) for p in sorted(directory.glob("*.json"))]


def ms(value: float) -> str:
    return f"{value:.1f}"


def errors(run: dict[str, Any]) -> str:
    total = sum(run["ingest"]["errors"].values()) + sum(
        sum(r["errors"].values()) for r in run["reads"].values()
    )
    return str(total)


def top_wait(run: dict[str, Any]) -> str:
    waits = run["db_active_waits"]
    if not waits:
        return "-"
    name, share = next(iter(waits.items()))
    return f"{name} {share:.0f}%"


def cpu(run: dict[str, Any]) -> str:
    c = run["cpu"]
    return f"{c['db']['mean']:.0f} / {c['api']['mean']:.0f} / {c['worker']['mean']:.0f}"


def ingest_table(runs: list[dict[str, Any]]) -> None:
    print(
        "| Writers | Batch | Accepted events/s | Requests/s | p50 ms | p95 ms | p99 ms | "
        "Errors | Max lag s | Max depth | CPU % db / api / worker | Load gen max CPU % | "
        "Top DB wait |"
    )
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---|")
    for r in sorted(runs, key=lambda r: (r["config"]["batch_size"], r["config"]["writers"])):
        i = r["ingest"]
        print(
            f"| {r['config']['writers']} | {r['config']['batch_size']} | "
            f"{i['accepted_per_s']:,.0f} | {i['rps']:,.0f} | {ms(i['p50'])} | {ms(i['p95'])} | "
            f"{ms(i['p99'])} | {errors(r)} | {r['rollup']['max_lag_s']:.1f} | "
            f"{r['rollup']['max_depth']:,} | {cpu(r)} | {max(r['loadgen_cpu_percent']):.0f} | "
            f"{top_wait(r)} |"
        )


def read_table(runs: list[dict[str, Any]]) -> None:
    print(
        "| Readers | Total req/s | "
        + " | ".join(f"{s} p50 / p95 / p99 ms" for s in SHAPES)
        + " | Errors | CPU % db / api | "
        "Active DB backends | Load gen max CPU % |"
    )
    print("|---:|---:|" + "---|" * len(SHAPES) + "---:|---|---:|---:|")
    for r in sorted(runs, key=lambda r: r["config"]["readers"]):
        total = sum(x["rps"] for x in r["reads"].values())
        cells = " | ".join(
            f"{ms(r['reads'][s]['p50'])} / {ms(r['reads'][s]['p95'])} / {ms(r['reads'][s]['p99'])}"
            for s in SHAPES
        )
        c = r["cpu"]
        print(
            f"| {r['config']['readers']} | {total:,.0f} | {cells} | {errors(r)} | "
            f"{c['db']['mean']:.0f} / {c['api']['mean']:.0f} | "
            f"{r['db_active_backends_mean']:.1f} | {max(r['loadgen_cpu_percent']):.0f} |"
        )


def mixed_tables(runs: list[dict[str, Any]]) -> None:
    ordered = sorted(runs, key=lambda r: r["ingest"]["accepted_per_s"])
    median = ordered[len(ordered) // 2]
    print(
        "| Run | Accepted events/s | Ingest req/s | Ingest p50 / p95 / p99 ms | Read req/s | "
        "Errors | Max lag s | Max depth | CPU % db / api / worker |"
    )
    print("|---|---:|---:|---|---:|---:|---:|---:|---|")
    for r in sorted(runs, key=lambda r: r["label"]):
        i = r["ingest"]
        mark = " (median)" if r is median else ""
        reads = sum(x["rps"] for x in r["reads"].values())
        print(
            f"| {r['label']}{mark} | {i['accepted_per_s']:,.0f} | {i['rps']:,.0f} | "
            f"{ms(i['p50'])} / {ms(i['p95'])} / {ms(i['p99'])} | {reads:,.0f} | {errors(r)} | "
            f"{r['rollup']['max_lag_s']:.1f} | {r['rollup']['max_depth']:,} | {cpu(r)} |"
        )
    print(f"\nMedian run ({median['label']}), per read shape:\n")
    print("| Shape | Req/s | p50 ms | p95 ms | p99 ms | Max ms |")
    print("|---|---:|---:|---:|---:|---:|")
    for s in SHAPES:
        x = median["reads"][s]
        print(
            f"| {s} | {x['rps']:,.1f} | {ms(x['p50'])} | {ms(x['p95'])} | {ms(x['p99'])} | "
            f"{ms(x['max'])} |"
        )


def followup_table(runs: list[dict[str, Any]]) -> None:
    print(
        "| Run | Writers / readers | Accepted events/s | Read req/s | Ingest p99 ms | "
        "Max lag s | Max depth | Max dead tuples | Fold calls / mean / max ms | "
        "CPU % db / api |"
    )
    print("|---|---|---:|---:|---:|---:|---:|---:|---|---|")
    for r in sorted(runs, key=lambda r: r["label"]):
        c, ro = r["config"], r["rollup"]
        fold = ro.get("fold")
        fold_cell = (
            f"{fold['calls']:,} / {fold['mean_ms']:.1f} / {fold['max_ms']:.1f}" if fold else "-"
        )
        reads = sum(x["rps"] for x in r["reads"].values())
        p99 = ms(r["ingest"]["p99"]) if c["writers"] else "-"
        print(
            f"| {r['label']} | {c['writers']} / {c['readers']} | "
            f"{r['ingest']['accepted_per_s']:,.0f} | {reads:,.0f} | {p99} | "
            f"{ro['max_lag_s']:.1f} | {ro['max_depth']:,} | "
            f"{ro.get('max_dead_tuples', 0):,} | {fold_cell} | "
            f"{r['cpu']['db']['mean']:.0f} / {r['cpu']['api']['mean']:.0f} |"
        )


def after_fix_table(runs: list[dict[str, Any]]) -> None:
    """The scenario 4 mix after the naptime fix (ab-nap1-* runs), median marked."""
    ordered = sorted(runs, key=lambda r: r["ingest"]["accepted_per_s"])
    median = ordered[len(ordered) // 2]
    print(
        "| Run | Accepted events/s | Ingest req/s | Ingest p50 / p95 / p99 ms | Read req/s | "
        + " | ".join(f"{s} p50 / p95 / p99 ms" for s in SHAPES)
        + " | Max lag s | Max depth | Errors |"
    )
    print("|---|---:|---:|---|---:|" + "---|" * len(SHAPES) + "---:|---:|---:|")
    for r in sorted(runs, key=lambda r: r["label"]):
        i = r["ingest"]
        reads = sum(x["rps"] for x in r["reads"].values())
        shapes = " | ".join(
            f"{ms(r['reads'][s]['p50'])} / {ms(r['reads'][s]['p95'])} / {ms(r['reads'][s]['p99'])}"
            for s in SHAPES
        )
        mark = " (median)" if r is median else ""
        print(
            f"| {r['label']}{mark} | {i['accepted_per_s']:,.0f} | {i['rps']:,.0f} | "
            f"{ms(i['p50'])} / {ms(i['p95'])} / {ms(i['p99'])} | {reads:,.0f} | {shapes} | "
            f"{r['rollup']['max_lag_s']:.1f} | {r['rollup']['max_depth']:,} | {errors(r)} |"
        )


def main() -> None:
    runs = load(Path(sys.argv[1] if len(sys.argv) > 1 else "bench-results"))
    groups = {p: [r for r in runs if r["label"].startswith(p)] for p in ("s1", "s2", "s3", "s4")}
    print("### Scenario 1 and 2: ingest\n")
    ingest_table(groups["s1"] + groups["s2"])
    print("\n### Scenario 3: reads\n")
    read_table(groups["s3"])
    print("\n### Scenario 4: mixed\n")
    mixed_tables(groups["s4"])
    after_fix = [r for r in runs if r["label"].startswith("ab-nap1-")]
    if after_fix:
        print("\n### Mixed load after the fix (median of 3, ab-nap1-*)\n")
        after_fix_table(after_fix)
    others = [r for r in runs if not any(r["label"].startswith(p) for p in groups)]
    if others:
        print("\n### Follow-up runs\n")
        followup_table(others)


if __name__ == "__main__":
    main()
