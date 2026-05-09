#!/usr/bin/env python3
"""Render envoy config, run nighthawk against it, save results."""

import argparse
import datetime as dt
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "bench" / "results"
TEMPLATE = ROOT / "bench" / "envoy.yaml.tmpl"
RENDERED = ROOT / "envoy" / "envoy.yaml"
ADMIN = "http://localhost:9901"

POLICIES = {
    "round_robin": """          - typed_extension_config:
              name: envoy.load_balancing_policies.round_robin
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.round_robin.v3.RoundRobin""",
    "least_request": """          - typed_extension_config:
              name: envoy.load_balancing_policies.least_request
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.least_request.v3.LeastRequest
                choice_count: 2""",
    "random": """          - typed_extension_config:
              name: envoy.load_balancing_policies.random
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.random.v3.Random""",
    "my_lb": """          - typed_extension_config:
              name: envoy.load_balancing_policies.dynamic_modules
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.dynamic_modules.v3.DynamicModulesLoadBalancerConfig
                dynamic_module_config:
                  name: my_lb
                lb_policy_name: my_lb""",
}


def _progress_bar(label, total_seconds, stop_event):
    bar_width = 32
    for elapsed in range(total_seconds + 1):
        if stop_event.is_set():
            break
        filled = int(bar_width * elapsed / total_seconds)
        bar = "#" * filled + "-" * (bar_width - filled)
        sys.stderr.write(f"\r  [{bar}] {elapsed:3d}/{total_seconds}s  {label}")
        sys.stderr.flush()
        if elapsed < total_seconds:
            stop_event.wait(1.0)
    sys.stderr.write("\n")
    sys.stderr.flush()


def compose(*args, env=None, capture=False, check=True):
    full = os.environ.copy() | (env or {})
    return subprocess.run(
        ["docker", "compose", *args],
        cwd=ROOT,
        env=full,
        check=check,
        capture_output=capture,
        text=True,
    )


def wait_cluster_healthy(replicas, timeout=60):
    deadline = time.time() + timeout
    target = f"cluster.backend.membership_healthy: {replicas}"
    while time.time() < deadline:
        try:
            stats = urllib.request.urlopen(f"{ADMIN}/stats", timeout=2).read().decode()
            if target in stats:
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"cluster never reached {replicas} healthy hosts")


def render(policy):
    text = TEMPLATE.read_text().replace("__LB_POLICY_BLOCK__", POLICIES[policy])
    RENDERED.write_text(text)


def run_nighthawk(rps, duration, network):
    proc = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--network",
            network,
            "--entrypoint",
            "nighthawk_client",
            "envoyproxy/nighthawk-dev:latest",
            "--rps",
            str(rps),
            "--duration",
            str(duration),
            "--concurrency",
            "2",
            "--connections",
            "10",
            "--output-format",
            "json",
            "http://envoy:10000/work",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    start = proc.stdout.find("{")
    if start < 0:
        sys.stderr.write(proc.stderr)
        raise RuntimeError(f"nighthawk produced no JSON (exit {proc.returncode})")
    return json.loads(proc.stdout[start:])


PCT_TARGETS = [(0.5, "p50"), (0.95, "p95"), (0.99, "p99"), (0.999, "p999")]


def duration_to_ms(s):
    return float(s.rstrip("s")) * 1000.0 if isinstance(s, str) else 0.0


def nearest(percentiles, target):
    best = min(percentiles, key=lambda p: abs(p["percentile"] - target))
    return duration_to_ms(best["duration"])


def summarize(nh):
    results = nh.get("results", [])
    glob = next(
        (r for r in results if r.get("name") == "global"),
        results[-1] if results else {},
    )
    counters = {c["name"]: int(c.get("value", 0)) for c in glob.get("counters", [])}
    stats = {}
    for s in glob.get("statistics", []):
        pcts_raw = s.get("percentiles", [])
        if not pcts_raw or int(s.get("count", 0)) == 0:
            continue
        pcts = {name: nearest(pcts_raw, t) for t, name in PCT_TARGETS}
        stats[s["id"]] = {"count": int(s.get("count", 0)), "percentiles_ms": pcts}
    return {"counters": counters, "statistics": stats}


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--policy", required=True, choices=sorted(POLICIES))
    p.add_argument("--replicas", type=int, default=8)
    p.add_argument("--rps", type=int, default=200)
    p.add_argument("--duration", type=int, default=30)
    p.add_argument("--latency-base-ms", type=int, default=5)
    p.add_argument("--latency-jitter-ms", type=int, default=5)
    p.add_argument("--slow-latency-ms", type=int, default=200)
    p.add_argument("--slow-probability", type=float, default=0.0)
    p.add_argument("--label", default="")
    return p.parse_args()


def main():
    args = parse_args()
    ts = dt.datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    run_id = f"{ts}-{args.policy}-r{args.replicas}-{args.rps}rps"
    if args.label:
        run_id += f"-{args.label}"
    out = RESULTS / run_id
    out.mkdir(parents=True, exist_ok=True)
    (out / "config.json").write_text(
        json.dumps(vars(args) | {"run_id": run_id}, indent=2)
    )

    render(args.policy)
    shutil.copy(RENDERED, out / "envoy.yaml")

    env = {
        "LATENCY_BASE_MS": str(args.latency_base_ms),
        "LATENCY_JITTER_MS": str(args.latency_jitter_ms),
        "SLOW_LATENCY_MS": str(args.slow_latency_ms),
        "SLOW_PROBABILITY": str(args.slow_probability),
    }

    try:
        print("[1/4] starting containers (build + recreate) ...")
        t0 = time.time()
        compose(
            "up",
            "-d",
            "--build",
            "--force-recreate",
            "--scale",
            f"service={args.replicas}",
            "envoy",
            "service",
            env=env,
        )
        print(f"[1/4] done ({time.time() - t0:.0f}s)")

        print(f"[2/4] waiting for {args.replicas} healthy backends ...")
        t0 = time.time()
        wait_cluster_healthy(args.replicas)
        print(f"[2/4] done ({time.time() - t0:.0f}s)")

        urllib.request.urlopen(
            urllib.request.Request(f"{ADMIN}/reset_counters", method="POST"), timeout=5
        ).read()

        print(f"[3/4] running nighthawk ({args.duration}s @ {args.rps} rps) ...")
        stop = threading.Event()
        t = threading.Thread(
            target=_progress_bar,
            args=("nighthawk", args.duration, stop),
            daemon=True,
        )
        t.start()
        nh = run_nighthawk(args.rps, args.duration, f"{ROOT.name.lower()}_default")
        stop.set()
        t.join()
        print("[3/4] done")
        (out / "nighthawk.json").write_text(json.dumps(nh, indent=2))

        envoy_stats = (
            urllib.request.urlopen(f"{ADMIN}/stats", timeout=10).read().decode()
        )
        (out / "envoy_stats.txt").write_text(envoy_stats)

        summary = summarize(nh) | {"run_id": run_id, "config": vars(args)}
        (out / "summary.json").write_text(json.dumps(summary, indent=2))
        print(f"[bench] done -> {out}")
    finally:
        print("[4/4] tearing down containers ...")
        compose("down", "-v", check=False)
        print("[4/4] done")


if __name__ == "__main__":
    main()
