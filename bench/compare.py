#!/usr/bin/env python3
"""Print a comparison table across runs in bench/results/."""

import json
import sys
from pathlib import Path

RESULTS = Path(__file__).resolve().parent / "results"
KEY_PCTS = ["p50", "p95", "p99", "p999"]
LATENCY_STAT = "benchmark_http_client.request_to_response"


def load(run_dir):
    summary = json.loads((run_dir / "summary.json").read_text())
    cfg = summary.get("config", {})
    pcts = summary.get("statistics", {}).get(LATENCY_STAT, {}).get("percentiles_ms", {})
    counters = summary.get("counters", {})
    sent = counters.get("upstream_rq_total", 0)
    ok = counters.get("benchmark.http_2xx", 0)
    return {
        "run": run_dir.name,
        "policy": cfg.get("policy", "?"),
        "rps": cfg.get("rps", "?"),
        "replicas": cfg.get("replicas", "?"),
        "sent": sent,
        "non_2xx": sent - ok,
        **{p: pcts.get(p) for p in KEY_PCTS},
    }


def main():
    dirs = sorted(
        d for d in RESULTS.iterdir() if d.is_dir() and (d / "summary.json").exists()
    )
    if not dirs:
        print("no results in bench/results/")
        return 1
    rows = [load(d) for d in dirs]
    cols = [
        "run",
        "policy",
        "replicas",
        "rps",
        "sent",
        "non_2xx",
        "p50",
        "p95",
        "p99",
        "p999",
    ]
    widths = {
        c: max(
            len(c),
            *(
                len(f"{r[c]:.2f}" if isinstance(r[c], float) else str(r[c]))
                for r in rows
            ),
        )
        for c in cols
    }
    print(" | ".join(c.ljust(widths[c]) for c in cols))
    print("-+-".join("-" * widths[c] for c in cols))
    for r in rows:
        cells = [f"{r[c]:.2f}" if isinstance(r[c], float) else str(r[c]) for c in cols]
        print(" | ".join(cell.ljust(widths[c]) for cell, c in zip(cells, cols)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
