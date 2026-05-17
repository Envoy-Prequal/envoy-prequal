#!/usr/bin/env python3
"""Print a comparison table across runs in bench/results/."""

import json
import sys
from pathlib import Path

RESULTS = Path(__file__).resolve().parent / "results"
PCTS = ["p50", "p95", "p99", "p999"]
LATENCY = "benchmark_http_client.request_to_response"
COLS = ["run", "sent", "non_2xx", *PCTS]


def fmt(value):
    return f"{value:.2f}" if isinstance(value, float) else str(value)


def load(run_dir):
    summary_path = run_dir / "summary.json"
    error_path = run_dir / "error.log"

    if not summary_path.exists() and error_path.exists():
        return {"run": run_dir.name, **{col: "errored" for col in COLS if col != "run"}}

    summary = json.loads(summary_path.read_text())
    percentiles = (
        summary.get("statistics", {}).get(LATENCY, {}).get("percentiles_ms", {})
    )
    counters = summary.get("counters", {})
    sent = counters.get("upstream_rq_total", 0)
    return {
        "run": run_dir.name,
        "sent": sent,
        "non_2xx": sent - counters.get("benchmark.http_2xx", 0),
        **{p: percentiles.get(p) for p in PCTS},
    }


def main():
    dirs = sorted(
        d
        for d in RESULTS.iterdir()
        if d.is_dir() and ((d / "summary.json").exists() or (d / "error.log").exists())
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
