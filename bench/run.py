#!/usr/bin/env python3
"""Run the bench: build, up, wait, nighthawk, save, down.
All config lives in docker-compose.yml and envoy/envoy.yaml."""

import datetime as dt
import json
import re
import subprocess
import sys
import time
import urllib.request
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "bench" / "results"
ADMIN = "http://localhost:9901"
PCTS = [(0.5, "p50"), (0.95, "p95"), (0.99, "p99"), (0.999, "p999")]
MEMBERSHIP_RE = re.compile(
    r"^cluster\.backend\.membership_(total|healthy):\s*(\d+)", re.M)


def compose(*args, check=True, **kwargs):
    return subprocess.run(["docker", "compose", *args], cwd=ROOT,
                          text=True, check=check, **kwargs)


def get(path, timeout=5):
    return urllib.request.urlopen(f"{ADMIN}{path}", timeout=timeout).read().decode()


def post(path, timeout=5):
    req = urllib.request.Request(f"{ADMIN}{path}", method="POST")
    urllib.request.urlopen(req, timeout=timeout).read()


@contextmanager
def step(label):
    print(f"... {label}")
    started = time.time()
    yield
    print(f"    {time.time() - started:.0f}s")


def wait_healthy(timeout=120):
    """membership_total > 0 == membership_healthy, stable for 3 reads."""
    deadline = time.time() + timeout
    last_total = stable = 0
    while time.time() < deadline:
        try:
            membership = {k: int(v) for k, v in MEMBERSHIP_RE.findall(get("/stats", timeout=2))}
            total = membership.get("total", 0)
            healthy = membership.get("healthy", 0)
            if total > 0 and total == healthy:
                stable = stable + 1 if total == last_total else 1
                if stable >= 3:
                    return total
                last_total = total
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError("cluster never stabilized")


def run_nighthawk():
    proc = compose("run", "--rm", "-T", "nighthawk",
                   capture_output=True, check=False)
    json_start = proc.stdout.find("{")
    if json_start < 0:
        sys.stderr.write(proc.stderr)
        raise RuntimeError(f"nighthawk: no JSON (exit {proc.returncode})")
    return json.loads(proc.stdout[json_start:])


def nearest_ms(percentiles, target):
    closest = min(percentiles, key=lambda p: abs(p["percentile"] - target))
    return float(closest["duration"].rstrip("s")) * 1000.0


def summarize(nighthawk):
    results = nighthawk["results"]
    global_result = next((r for r in results if r["name"] == "global"), results[-1])
    stats = {}
    for stat in global_result.get("statistics", []):
        percentiles = stat.get("percentiles") or []
        if not percentiles or not int(stat.get("count", 0)):
            continue
        stats[stat["id"]] = {
            "count": int(stat["count"]),
            "percentiles_ms": {name: nearest_ms(percentiles, t) for t, name in PCTS},
        }
    counters = {c["name"]: int(c["value"]) for c in global_result.get("counters", [])}
    return {"counters": counters, "statistics": stats}


def main():
    out_dir = RESULTS / dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    out_dir.mkdir(parents=True, exist_ok=True)

    try:
        with step("build rust module"):
            compose("--profile", "build", "run", "--rm", "--build", "my-lb-builder")
        with step("start containers"):
            compose("--profile", "bench", "up", "-d", "--build")
        with step("wait for cluster"):
            replicas = wait_healthy()
        post("/reset_counters")
        with step("run nighthawk"):
            nighthawk = run_nighthawk()

        (out_dir / "nighthawk.json").write_text(json.dumps(nighthawk, indent=2))
        (out_dir / "envoy_stats.txt").write_text(get("/stats", timeout=10))
        (out_dir / "compose.yml").write_text(compose("config", capture_output=True).stdout)
        (out_dir / "envoy.yaml").write_text((ROOT / "envoy" / "envoy.yaml").read_text())
        (out_dir / "summary.json").write_text(json.dumps(summarize(nighthawk), indent=2))
        print(f"\n=> {replicas} backends, results in {out_dir}")
    finally:
        with step("tear down"):
            compose("down", "-v", check=False)


if __name__ == "__main__":
    main()
