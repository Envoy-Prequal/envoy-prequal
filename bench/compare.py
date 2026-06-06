#!/usr/bin/env python3
"""Print a comparison table across runs in bench/results/. A run dir holds either a
single summary.json or repNN/ subdirs, aggregated as mean±95% CI across reps."""

import json
import statistics
import sys
from pathlib import Path

RESULTS = Path(__file__).resolve().parent / "results"
PCTS = ["p50", "p95", "p99", "p999"]
LATENCY = "benchmark_http_client.request_to_response"
COLS = ["run", "sent", "non_2xx", *PCTS, "reps", "cpu%"]
Z95 = 1.96  # normal z-score for a 95% confidence interval


def fmt(value):
    return f"{value:.2f}" if isinstance(value, float) else str(value)


def mean_ci(values):
    if len(values) == 1:
        return values[0]
    half = Z95 * statistics.stdev(values) / len(values) ** 0.5
    return f"{statistics.mean(values):.1f}±{half:.1f}"


def load(run_dir):
    paths = sorted(run_dir.glob("rep*/summary.json")) or [run_dir / "summary.json"]
    if not paths[0].exists():
        return {"run": run_dir.name, **{col: "errored" for col in COLS[1:]}}

    summaries = [json.loads(p.read_text()) for p in paths]
    sent = sum(s["counters"].get("upstream_rq_total", 0) for s in summaries)
    ok = sum(s["counters"].get("benchmark.http_2xx", 0) for s in summaries)
    latencies = [s["statistics"][LATENCY]["percentiles_ms"] for s in summaries]
    cpu = [s["backend_cpu"]["pct_pool"] for s in summaries if "backend_cpu" in s]
    return {
        "run": run_dir.name,
        "sent": sent,
        "non_2xx": sent - ok,
        **{p: mean_ci([lat.get(p, 0) for lat in latencies]) for p in PCTS},
        "reps": len(summaries),
        "cpu%": mean_ci(cpu) if cpu else "-",
    }


def main():
    dirs = sorted(
        d
        for d in RESULTS.iterdir()
        if d.is_dir()
        and (
            (d / "summary.json").exists()
            or (d / "error.log").exists()
            or any(d.glob("rep*/summary.json"))
        )
    )
    if not dirs:
        print("no results in bench/results/")
        return 1

    rows = [load(d) for d in dirs]
    widths = {
        col: max(len(col), max(len(fmt(row[col])) for row in rows)) for col in COLS
    }

    def format_row(values):
        return " | ".join(fmt(v).ljust(widths[col]) for v, col in zip(values, COLS))

    print(format_row(COLS))
    print("-+-".join("-" * widths[col] for col in COLS))
    for row in rows:
        print(format_row(row[col] for col in COLS))
    return 0


if __name__ == "__main__":
    sys.exit(main())
