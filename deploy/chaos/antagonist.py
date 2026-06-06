#!/usr/bin/env python3
"""Realistic CPU antagonist: each backend pod runs an independent ON/OFF process
(exponential dwells, ~25% duty) so at any instant a fluctuating random subset is
contended -- the "cracks of spare capacity" Prequal exploits. ON = one stress-ng
worker at LOAD% injected into the `service` container's cgroup (= its pinned core
in the multi-node profile, leaving the service its allocation floor) via a per-pod
Chaos Mesh StressChaos; OFF removes it. The schedule is seeded by sorted pod *index* (not
name), so the same --seed yields an identical contention timeline on every box,
keeping a cross-box policy comparison apples-to-apples. Launch in the background
alongside run_k8s.py; it waits for the pods, then drives the schedule and deletes
its StressChaos on exit.
"""

import argparse
import json
import random
import signal
import subprocess
import sys
import time

NS = "prequal"
SELECTOR = "app=prequal-backend"
MEAN_ON = 30.0  # mean busy dwell (s)
MEAN_OFF = 90.0  # mean idle dwell (s)  -> duty = ON/(ON+OFF) = 25%
WORKERS = 1  # stress-ng cpu workers per active pod
LOAD = 40  # per-worker load %: the co-tenant's share of the pinned core (service floor = 60%)
DUTY = MEAN_ON / (MEAN_ON + MEAN_OFF)
DEVNULL = subprocess.DEVNULL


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
    if on:
        kc(["apply", "-f", "-"], input=manifest(pod), stdout=DEVNULL)
    else:
        kc(
            ["delete", "stresschaos", f"antag-{pod}", "--ignore-not-found"],
            stdout=DEVNULL,
        )


def cleanup():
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
    events = schedule(len(names), a.duration, random.Random(a.seed))
    print(
        f"antagonist: {len(names)} pods, {len(events)} events, "
        f"duty {DUTY:.0%}, seed {a.seed}, {a.duration:.0f}s",
        flush=True,
    )
    drive(events, names, a.duration)


if __name__ == "__main__":
    main()
