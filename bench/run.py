#!/usr/bin/env python3
"""Run the bench: build, up, wait, nighthawk, save, down.
All config lives in docker-compose.yml and envoy/envoy.yaml."""

import argparse
import datetime as dt
import json
import os
import re
import subprocess
import sys
import time
import traceback
import urllib.request
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BENCH = ROOT / "bench"
RESULTS = BENCH / "results"
ADMIN = "http://localhost:9901"
PCTS = [(0.5, "p50"), (0.95, "p95"), (0.99, "p99"), (0.999, "p999")]
MEMBERSHIP_RE = re.compile(
    r"^cluster\.backend\.membership_(total|healthy):\s*(\d+)", re.M
)


# https://www.envoyproxy.io/docs/envoy/latest/api-v3/config/load_balancing_policies/load_balancing_policies#envoy-v3-api-config-load-balancer-policies
POLICIES = {
    "round_robin": """
        - typed_extension_config:
              name: envoy.load_balancing_policies.round_robin
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.round_robin.v3.RoundRobin
    """,
    "least_request": """
        - typed_extension_config:
              name: envoy.load_balancing_policies.least_request
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.least_request.v3.LeastRequest
                choice_count: 2
                selection_method: N_CHOICES
    """,
    "random": """
        - typed_extension_config:
              name: envoy.load_balancing_policies.random
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.random.v3.Random
    """,
    "peak_ewma": """
        - typed_extension_config:
              name: envoy.load_balancing_policies.peak_ewma
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.peak_ewma.v3alpha.PeakEwma
    """,
    "prequal": """
        - typed_extension_config:
              name: envoy.load_balancing_policies.dynamic_modules
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.dynamic_modules.v3.DynamicModulesLoadBalancerConfig
                dynamic_module_config:
                  name: prequal
                lb_policy_name: prequal
    """,
}

HTTP_FILTERS = {
    "peak_ewma": """
                  # HTTP filter configuration - required for RTT measurement
                  - name: envoy.filters.http.peak_ewma
                    typed_config:
                      "@type": type.googleapis.com/envoy.extensions.filters.http.peak_ewma.v3alpha.PeakEwmaConfig
    """,
}


def parse_args():
    parser = argparse.ArgumentParser(description="Run benchmark and save results")
    parser.add_argument("--policy", default="prequal", help="policy name")
    parser.add_argument("--profile", default="realistic", help="profile name")
    parser.add_argument(
        "--extensive", action="store_true", help="run for 10m with much higher load"
    )
    parser.add_argument(
        "--grafana-server-root-url",
        help="override Grafana root URL (default http://localhost:3000/)",
    )

    return parser.parse_args()


def compose(*args, check=True, **kwargs):
    return subprocess.run(
        ["docker", "compose", *args], cwd=ROOT, text=True, check=check, **kwargs
    )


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
            membership = {
                k: int(v) for k, v in MEMBERSHIP_RE.findall(get("/stats", timeout=2))
            }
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
    proc = compose(
        "--profile",
        "bench",
        "--profile",
        "nighthawk",
        "run",
        "--rm",
        "-T",
        "nighthawk",
        capture_output=True,
        check=False,
    )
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


def generate_config(out_dir, policy):
    template = (BENCH / "envoy.tmpl.yaml").read_text()
    config = template.replace("###LOAD_BALANCING_POLICY###", POLICIES[policy]).replace(
        "###HTTP_FILTER###", HTTP_FILTERS.get(policy, "")
    )
    (out_dir / "envoy.yaml").write_text(config)


def main():
    args = parse_args()

    if args.extensive:
        os.environ["NIGHTHAWK_DURATION"] = "600"
        os.environ["NIGHTHAWK_RPS"] = "1000"
        os.environ["NIGHTHAWK_CONCURRENCY"] = "8"
        os.environ["NIGHTHAWK_CONNECTIONS"] = "40"

        os.environ["FAST_HASH"] = "450000"
        os.environ["FAST_HASH_SD"] = "90000"
        os.environ["FAST_RAM"] = "450"
        os.environ["FAST_RAM_SD"] = "90"
        os.environ["FAST_IO"] = "45"
        os.environ["FAST_IO_SD"] = "15"
        os.environ["MEDIUM_HASH"] = "3000000"
        os.environ["MEDIUM_HASH_SD"] = "600000"
        os.environ["MEDIUM_RAM"] = "15000"
        os.environ["MEDIUM_RAM_SD"] = "3000"
        os.environ["MEDIUM_IO"] = "1500"
        os.environ["MEDIUM_IO_SD"] = "300"
        os.environ["SLOW_HASH"] = "15000000"
        os.environ["SLOW_HASH_SD"] = "3000000"
        os.environ["SLOW_RAM"] = "3000"
        os.environ["SLOW_RAM_SD"] = "600"
        os.environ["SLOW_IO"] = "300"
        os.environ["SLOW_IO_SD"] = "60"

    if args.grafana_server_root_url:
        os.environ["GF_SERVER_ROOT_URL"] = args.grafana_server_root_url

    timestamp = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    out_dir = RESULTS / f"{args.policy}-{args.profile}-{timestamp}"
    out_dir.mkdir(parents=True, exist_ok=True)

    profiles = ["--profile", "bench", "--profile", "grafana", "--profile", args.profile]

    try:
        with step("build rust module"):
            compose("--profile", "build", "run", "--rm", "--build", "builder")
        with step("generate envoy config"):
            generate_config(out_dir, args.policy)
        with step("start containers"):
            os.environ["ENVOY_CONFIG_PATH"] = str(out_dir / "envoy.yaml")
            compose(*profiles, "up", "-d", "--build")
            compose_config = compose(
                *profiles,
                "config",
                capture_output=True,
            ).stdout
            (out_dir / "compose.yml").write_text(compose_config)
            print("    grafana: http://localhost:3000  (admin/admin)")
        with step("wait for cluster"):
            replicas = wait_healthy()
        post("/reset_counters")
        with step("run nighthawk"):
            nighthawk = run_nighthawk()

        (out_dir / "nighthawk.json").write_text(json.dumps(nighthawk, indent=2))
        (out_dir / "envoy_stats.txt").write_text(get("/stats", timeout=10))
        (out_dir / "summary.json").write_text(
            json.dumps(summarize(nighthawk), indent=2)
        )
        print(f"\n=> {replicas} backends, results in {out_dir}")
    except Exception:
        (out_dir / "error.log").write_text(traceback.format_exc())
        print(f"\n=> Errored, find error log in {out_dir}")
        raise
    finally:
        with step("tear down"):
            compose("--profile", "*", "down", "-v", check=False)


if __name__ == "__main__":
    main()
