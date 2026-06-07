#!/usr/bin/env python3
"""CPU antagonist for the backend fleet. Every backend pod runs an independent ON/OFF
process with exponential dwell times (MEAN_ON / MEAN_OFF), so a fluctuating random
subset of replicas is contended at any instant. ON injects one stress-ng CPU worker at
LOAD% into the pod's `service` container cgroup via a per-pod Chaos Mesh StressChaos;
OFF deletes it. The schedule is derived from --seed and sorted pod index, so equal
seeds and fleet sizes reproduce the identical contention timeline. Start it before
driving load (it waits for the backend pods to be Running); it removes all of its
StressChaos objects on exit, SIGTERM included. While running it serves Prometheus
metrics on :9097: antagonist_load{pod} = injected load in cores (0 while OFF), and
antagonist_core_seconds_total = cumulative injected work across the fleet, which
lets the bench driver report service utilization net of the antagonist.
"""

import argparse
import json
import random
import signal
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NS = "prequal"
SELECTOR = "app=prequal-backend"
MEAN_ON = 30.0  # mean busy dwell (s)
MEAN_OFF = 90.0  # mean idle dwell (s)  -> duty = ON/(ON+OFF) = 25%
WORKERS = 1  # stress-ng cpu workers per active pod
LOAD = 40  # % of one CPU each worker consumes while ON
DUTY = MEAN_ON / (MEAN_ON + MEAN_OFF)
DEVNULL = subprocess.DEVNULL
METRICS_PORT = 9097
ACTIVE = {}  # pod -> injected load in cores, served by the metrics endpoint
INJECTED = [0.0, time.monotonic()]  # fleet-total injected core-seconds, last update


def account():
    """Fold the injection since the last rate change into the total; the rate is
    constant between changes, so this integrates the step function exactly."""
    now = time.monotonic()
    INJECTED[0] += sum(ACTIVE.values()) * (now - INJECTED[1])
    INJECTED[1] = now


class Metrics(BaseHTTPRequestHandler):
    def do_GET(self):
        total = INJECTED[0] + sum(ACTIVE.values()) * (time.monotonic() - INJECTED[1])
        body = (
            "".join(
                f'antagonist_load{{pod="{p}"}} {v}\n' for p, v in sorted(ACTIVE.items())
            )
            + f"antagonist_core_seconds_total {total:.3f}\n"
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


def serve_metrics():
    """Best-effort: a failed bind disables metrics but never the run."""
    try:
        srv = ThreadingHTTPServer(("", METRICS_PORT), Metrics)
    except OSError as e:
        print(f"antagonist: metrics disabled ({e})", flush=True)
        return
    threading.Thread(target=srv.serve_forever, daemon=True).start()


def kc(args, **kw):
    return subprocess.run(["kubectl", "-n", NS, *args], text=True, check=False, **kw)


def pods():
    r = kc(
        [
            "get",
            "pods",
            "-l",
            SELECTOR,
            "--field-selector=status.phase=Running",
            "-o",
            "jsonpath={.items[*].metadata.name}",
        ],
        capture_output=True,
    )
    return sorted(r.stdout.split())


def wait_pods():
    """Block until the running-pod count is nonzero and stable across two polls."""
    prev = -1
    while True:
        p = pods()
        if p and len(p) == prev:
            return p
        prev = len(p)
        time.sleep(5)


def schedule(n, duration, rng):
    """Pure: per-pod independent ON/OFF chain -> time-sorted (t, index, on) events."""
    events = []
    for i in range(n):
        on = rng.random() < DUTY  # random initial phase, no synchronized warmup
        t = 0.0
        if on:
            events.append((0.0, i, True))
        while True:
            t += rng.expovariate(1.0 / (MEAN_ON if on else MEAN_OFF))
            if t >= duration:
                break
            on = not on
            events.append((t, i, on))
    events.sort()
    return events


def manifest(pod):
    return json.dumps(
        {
            "apiVersion": "chaos-mesh.org/v1alpha1",
            "kind": "StressChaos",
            "metadata": {
                "name": f"antag-{pod}",
                "namespace": NS,
                "labels": {"antagonist": "1"},
            },
            "spec": {
                "mode": "all",
                "selector": {"pods": {NS: [pod]}},
                "containerNames": ["service"],
                "stressors": {"cpu": {"workers": WORKERS, "load": LOAD}},
            },
        }
    )


def stress(pod, on):
    account()
    ACTIVE[pod] = WORKERS * LOAD / 100 if on else 0.0
    if on:
        kc(["apply", "-f", "-"], input=manifest(pod), stdout=DEVNULL)
    else:
        kc(
            ["delete", "stresschaos", f"antag-{pod}", "--ignore-not-found"],
            stdout=DEVNULL,
        )


def cleanup():
    account()
    for p in ACTIVE:
        ACTIVE[p] = 0.0
    kc(
        ["delete", "stresschaos", "-l", "antagonist=1", "--ignore-not-found"],
        stdout=DEVNULL,
    )
    print("antagonist: cleaned up", flush=True)


def drive(events, names, duration):
    start = time.monotonic()
    try:
        for t, i, on in events:
            dt = start + t - time.monotonic()
            if dt > 0:
                time.sleep(dt)
            stress(names[i], on)
            print(f"[{t:6.0f}s] {names[i]} {'ON ' if on else 'off'}", flush=True)
        dt = start + duration - time.monotonic()
        if dt > 0:
            time.sleep(dt)
    finally:
        cleanup()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--duration", type=float, default=3600, help="seconds")
    a = ap.parse_args()
    signal.signal(
        signal.SIGTERM, lambda *_: sys.exit(0)
    )  # SIGTERM -> finally -> cleanup
    names = wait_pods()
    ACTIVE.update({n: 0.0 for n in names})
    serve_metrics()
    events = schedule(len(names), a.duration, random.Random(a.seed))
    print(
        f"antagonist: {len(names)} pods, {len(events)} events, "
        f"duty {DUTY:.0%}, seed {a.seed}, {a.duration:.0f}s",
        flush=True,
    )
    drive(events, names, a.duration)


if __name__ == "__main__":
    main()
