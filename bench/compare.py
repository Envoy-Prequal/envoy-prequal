#!/usr/bin/env python3
"""Print a comparison table across runs in bench/results/. A run dir holds either a
single summary.json or repNN/ subdirs, aggregated as mean±95% CI across reps."""

import datetime as dt
import json
import statistics
import sys
from pathlib import Path

RESULTS = Path(__file__).resolve().parent / "results"
PCTS = ["p50", "p95", "p99", "p999"]
LATENCY = "benchmark_http_client.request_to_response"
COLS = ["policy", "date", "rps", "sent", "non_2xx", *PCTS, "reps", "cpu%"]
Z95 = 1.96  # normal z-score for a 95% confidence interval
TIMESTAMP = "%Y%m%dT%H%M%SZ"  # run-dir suffix written by the drivers


def fmt(value):
    return f"{value:.2f}" if isinstance(value, float) else str(value)


def mean_ci(values):
    if len(values) == 1:
        return values[0]
    half = Z95 * statistics.stdev(values) / len(values) ** 0.5
    return f"{statistics.mean(values):.1f}±{half:.1f}"


def ident(name):
    """Split '<policy>-<profile>-<timestamp>' into a policy and readable date."""
    try:
        policy, _profile, ts = name.rsplit("-", 2)
        date = dt.datetime.strptime(ts, TIMESTAMP).strftime("%Y-%m-%d %H:%M")
        return policy, date
    except ValueError:
        return name, "-"


def exec_duration(summary_path):
    """Actual load duration (s) from the rep's nighthawk.json; 0 if unavailable."""
    nighthawk = summary_path.parent / "nighthawk.json"
    if nighthawk.exists():
        for result in json.loads(nighthawk.read_text()).get("results", []):
            if result.get("name") == "global":
                return float(str(result.get("execution_duration", "0s")).rstrip("s"))
    return 0.0


def load(run_dir):
    policy, date = ident(run_dir.name)
    paths = sorted(run_dir.glob("rep*/summary.json")) or [run_dir / "summary.json"]
    if not paths[0].exists():
        return {"policy": policy, "date": date, **{col: "errored" for col in COLS[2:]}}

    summaries = [json.loads(p.read_text()) for p in paths]
    totals = [s["counters"].get("upstream_rq_total", 0) for s in summaries]
    ok = sum(s["counters"].get("benchmark.http_2xx", 0) for s in summaries)
    latencies = [s["statistics"][LATENCY]["percentiles_ms"] for s in summaries]
    cpu = [s["backend_cpu"]["pct_pool"] for s in summaries if "backend_cpu" in s]
    rps = [
        total / dur
        for total, dur in zip(totals, (exec_duration(p) for p in paths))
        if dur
    ]
    return {
        "policy": policy,
        "date": date,
        "rps": mean_ci([round(r, 1) for r in rps]) if rps else "-",
        "sent": sum(totals),
        "non_2xx": sum(totals) - ok,
        **{p: mean_ci([lat.get(p, 0) for lat in latencies]) for p in PCTS},
        "reps": len(summaries),
        "cpu%": mean_ci(cpu) if cpu else "-",
    }


def main():
    dirs = sorted(d for d in RESULTS.iterdir() if d.is_dir())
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
