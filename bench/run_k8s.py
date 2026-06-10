#!/usr/bin/env python3
"""Run the bench on k3s: build images, apply manifests, drive Nighthawk, collect.

Orchestration is k8s-native; config rendering, admin access, and result
summarising are reused from run.py so the Docker and k3s paths can't drift and
`compare.py` keeps working unchanged.
"""

import argparse
import datetime as dt
import json
import subprocess
import time
import urllib.request
from contextlib import contextmanager
from pathlib import Path

from run import RESULTS, generate_config, get, post, summarize, wait_healthy

NS = "prequal"
ROOT = Path(__file__).resolve().parent.parent
DEPLOY = ROOT / "deploy"
ENVOY = ROOT / "envoy"
TAG = "dev"
REGISTRY = "10.10.2.5:30500"  # testbed registry (deploy/registry.yaml)
NIGHTHAWK_CONCURRENCY = 4  # workers; sized to the Job's pinned cores
# Backend CPU is read from the kubelet Summary API of each backend node: cumulative
# per-container counters that stay accurate under load (metrics-server does not) and
# work across nodes. Every backend `service` container is pinned to one exclusive
# core, so the available pool equals the running replica count. Reps averaging below
# 70% pool utilization are flagged in the run log.


def sh(*args, check=True, timeout=120, **kwargs):
    # Default per-call timeout so a stalled kubectl/API request fails fast instead of
    # hanging the whole run (and the server queue behind it) indefinitely.
    return subprocess.run(args, check=check, text=True, timeout=timeout, **kwargs)


def kubectl(*args, **kwargs):
    return sh("kubectl", "-n", NS, *args, **kwargs)


def backend_cpu_usec():
    """Cumulative CPU-microseconds of every backend `service` container, summed via
    the kubelet Summary API of each backend node; None if unavailable."""
    try:
        nodes = kubectl(
            "get",
            "nodes",
            "-l",
            "prequal/role=backend",
            "-o",
            "jsonpath={.items[*].metadata.name}",
            capture_output=True,
        ).stdout.split()
        total = 0
        for node in nodes:
            summary = json.loads(
                kubectl(
                    "get",
                    "--raw",
                    f"/api/v1/nodes/{node}/proxy/stats/summary",
                    capture_output=True,
                ).stdout
            )
            for pod in summary.get("pods", []):
                if pod["podRef"]["namespace"] != NS:
                    continue
                for container in pod.get("containers", []):
                    if container["name"] == "service":
                        total += (
                            container.get("cpu", {}).get("usageCoreNanoSeconds", 0)
                            // 1000
                        )
        return total or None
    except (
        subprocess.CalledProcessError,
        subprocess.TimeoutExpired,
        ValueError,
        KeyError,
    ):
        return None


def antagonist_core_sec():
    """Cumulative core-seconds injected by a running antagonist (its :9097 metrics,
    both processes run on the control node); 0.0 when none runs, so clean runs need
    no special casing and keep their historical meaning."""
    try:
        with urllib.request.urlopen("http://localhost:9097", timeout=2) as resp:
            lines = resp.read().decode().splitlines()
        return next(
            float(line.rsplit(" ", 1)[1])
            for line in lines
            if line.startswith("antagonist_core_seconds_total")
        )
    except (OSError, ValueError, StopIteration):
        return 0.0


def backend_pool_cores():
    """One exclusively pinned core per running backend replica."""
    pods = kubectl(
        "get",
        "pods",
        "-l",
        "app=prequal-backend",
        "--field-selector=status.phase=Running",
        "-o",
        "name",
        capture_output=True,
    ).stdout.split()
    return float(len(pods))


def image_ref(image, tag):
    """Local :dev images stay bare; any other tag is served by the testbed registry."""
    return f"{image}:{TAG}" if tag == TAG else f"{REGISTRY}/{image}:{tag}"


def build(tag, push):
    # --address: build into k3s's own containerd (k8s.io namespace) so the images
    # are visible to the cluster without a registry. With --push the images are
    # registry-qualified and pushed so the other nodes can pull them.
    sock = "/run/k3s/containerd/containerd.sock"
    repo = f"{REGISTRY}/" if push else ""
    nerdctl = ("sudo", "-n", "nerdctl", "--address", sock, "--namespace", "k8s.io")
    for target, image in (("ingress", "prequal-envoy"), ("backend", "prequal-backend")):
        ref = f"{repo}{image}:{tag}"
        # A cold Rust build is minutes, not seconds (sh's 120s default is a fail-fast
        # guard for stalled kubectl/API calls, not for builds). Give build/push their
        # own generous timeouts so a legitimate cold build can't trip the default and
        # 500 the bench server while buildkit is still finishing the image.
        sh(*nerdctl, "build", "--target", target, "-t", ref, str(ROOT), timeout=1800)
        if push:
            sh(*nerdctl, "push", "--insecure-registry", ref, timeout=600)


def apply_configmap(name, key, path):
    """Create/update a ConfigMap from an existing file (single source, no drift)."""
    manifest = kubectl(
        "create",
        "configmap",
        name,
        f"--from-file={key}={path}",
        "--dry-run=client",
        "-o",
        "yaml",
        capture_output=True,
    ).stdout
    kubectl("apply", "-f", "-", input=manifest)


def render_ingress_envoy(out_dir, policy):
    """Reuse run.py's policy substitution, then point the cluster at the k8s Service."""
    generate_config(out_dir, policy)  # writes out_dir/envoy.yaml with the policy
    cfg = out_dir / "envoy.yaml"
    cfg.write_text(
        cfg.read_text().replace(
            "address: service", f"address: backend.{NS}.svc.cluster.local"
        )
    )
    return cfg


def render_manifest(path, tag):
    """Manifests pin :dev; a CI run rewrites the refs to the registry's sha tag."""
    text = (DEPLOY / path).read_text()
    for image in ("prequal-backend", "prequal-envoy"):
        text = text.replace(f"image: {image}:{TAG}", f"image: {image_ref(image, tag)}")
    return text


def reset_backends(image_tag):
    """Bring up a fresh backend fleet (called per rep, so reps are independent).
    Backend state survives a rep — timed-out requests keep computing, so queues drain
    for minutes and overload leaves heaps near the memory limit — and a rolling image
    swap can deadlock on the zero-headroom fleet (every pinned core occupied + hard
    topology spread). Scaling to zero first clears both and avoids the deadlock; the
    apply restores the manifest replica counts. Tolerant of a not-yet-created fleet."""
    tiers = ("backend-fast", "backend-medium", "backend-slow")
    sh("kubectl", "-n", NS, "scale", "deploy", *tiers, "--replicas=0", check=False)
    sh(
        "kubectl",
        "-n",
        NS,
        "wait",
        "--for=delete",
        "pod",
        "-l",
        "app=prequal-backend",
        "--timeout=180s",
        check=False,
        timeout=240,
    )
    kubectl("apply", "-f", "-", input=render_manifest("backend.yaml", image_tag))
    for dep in tiers:
        kubectl("rollout", "status", f"deploy/{dep}", "--timeout=300s", timeout=360)


@contextmanager
def port_forward(target, *ports):
    # an orphaned forward from a killed run would block the bind
    local = ports[0].split(":")[0]
    subprocess.run(["fuser", "-k", f"{local}/tcp"], check=False, capture_output=True)
    proc = subprocess.Popen(["kubectl", "-n", NS, "port-forward", target, *ports])
    try:
        yield
    finally:
        proc.terminate()


def wait_fleet(expected, timeout=240):
    """wait_healthy() gates healthy == total and stability; re-poll it until the
    ingress STRICT_DNS has also resolved the full fleet, so the first rep cannot
    run against a partial member set."""
    deadline = time.monotonic() + timeout
    while True:
        total = wait_healthy()
        if total >= expected:
            return total
        if time.monotonic() > deadline:
            raise RuntimeError(f"fleet never fully resolved: {total}/{expected}")
        time.sleep(2)


def render_nighthawk(rps, duration):
    """Nighthawk's --rps is per worker: the requested aggregate is split evenly."""
    return (
        (DEPLOY / "nighthawk-job.tmpl.yaml")
        .read_text()
        .replace("###RPS###", str(rps // NIGHTHAWK_CONCURRENCY))
        .replace("###DURATION###", str(duration))
        .replace("###CONCURRENCY###", str(NIGHTHAWK_CONCURRENCY))
    )


def nighthawk_json(job):
    """Run the Nighthawk Job and return its result object from the pod logs."""
    kubectl("delete", "job", "nighthawk", "--ignore-not-found")
    kubectl("apply", "-f", "-", input=job)
    # Nighthawk can exit non-zero (connection-pool drain timeout under load) after it
    # has already emitted valid result JSON, so wait for the job to FINISH — complete
    # or failed — and read the logs either way rather than only on success.
    deadline = time.monotonic() + 3600
    while time.monotonic() < deadline:
        cond = kubectl(
            "get",
            "job",
            "nighthawk",
            "-o",
            "jsonpath={.status.conditions[*].type}",
            capture_output=True,
        ).stdout
        if "Complete" in cond or "Failed" in cond:
            break
        time.sleep(5)
    logs = kubectl("logs", "job/nighthawk", capture_output=True).stdout
    # Logs merge Nighthawk's stderr (info lines, a protobuf-text bootstrap dump) with
    # the stdout JSON, so scan for the object that actually parses as the result.
    decoder, i = json.JSONDecoder(), logs.find("{")
    while i != -1:
        try:
            obj, _ = decoder.raw_decode(logs[i:])
            if "results" in obj:
                return obj
        except ValueError:
            pass
        i = logs.find("{", i + 1)
    raise RuntimeError("nighthawk: no result JSON in logs")


@contextmanager
def antagonist(seed, duration, out_dir):
    """Drive the seeded antagonist for the span of the reps (no-op without a seed).
    Started only after the fleet is up — its pod capture must not see a rollout —
    and terminated afterwards (SIGTERM runs its StressChaos cleanup)."""
    if seed is None:
        yield
        return
    with (out_dir / "antagonist.log").open("w") as log:
        proc = subprocess.Popen(
            [
                "python3",
                str(DEPLOY / "chaos" / "antagonist.py"),
                "--seed",
                str(seed),
                "--duration",
                str(duration),
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    try:
        yield
    finally:
        # Teardown must never fail the run. The antagonist removes its own StressChaos
        # on SIGTERM; this is a backstop. Chaos Mesh finalizers can stall a blocking
        # delete for minutes, so fire it and don't wait (objects GC asynchronously, and
        # the next rep's fresh fleet is unaffected by stale chaos on deleted pods).
        proc.terminate()
        try:
            proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            proc.kill()
        kubectl(
            "delete",
            "stresschaos",
            "-l",
            "antagonist=1",
            "--ignore-not-found",
            "--wait=false",
            check=False,
        )


def run(args, job):
    policy, profile, reps = args.policy, args.profile, args.reps
    timestamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir = RESULTS / f"{policy}-{profile}-{timestamp}"
    out_dir.mkdir(parents=True, exist_ok=True)

    sh("kubectl", "apply", "-f", str(DEPLOY / "namespace.yaml"))
    apply_configmap("responder", "responder.yaml", ENVOY / "responder.yaml")
    apply_configmap("prequal", "prequal.json", ENVOY / "prequal.json")
    apply_configmap(
        "ingress-envoy", "envoy.yaml", render_ingress_envoy(out_dir, policy)
    )

    kubectl("apply", "-f", "-", input=render_manifest("ingress.yaml", args.image_tag))
    kubectl("rollout", "restart", "deploy/ingress")  # pick up the new policy ConfigMap
    kubectl("rollout", "status", "deploy/ingress", "--timeout=300s", timeout=360)

    replicas = 0
    with port_forward("svc/ingress", "9901:9901"):
        for i in range(reps):
            dest = out_dir / f"rep{i:02d}" if reps > 1 else out_dir
            dest.mkdir(parents=True, exist_ok=True)
            # A fresh fleet PER REP: backend heap/queue/ghost-work never carry across
            # reps, so each rep is an independent sample. The antagonist restarts too
            # (the pods it stresses are new each rep) and is reseeded identically.
            reset_backends(args.image_tag)
            pool = backend_pool_cores()
            replicas = wait_fleet(int(pool))
            with antagonist(args.antagonist_seed, args.duration + 120, dest):
                try:  # admin calls are best-effort — the result comes from the
                    post("/reset_counters")  # Nighthawk logs, not the ingress counters
                except OSError:
                    pass
                cpu0, ant0, clock0 = (
                    backend_cpu_usec(),
                    antagonist_core_sec(),
                    time.monotonic(),
                )
                nighthawk = nighthawk_json(job)
                cpu1, ant1, clock1 = (
                    backend_cpu_usec(),
                    antagonist_core_sec(),
                    time.monotonic(),
                )
                try:  # the rep's ingress counters; reset above, snapshotted after
                    stats = get("/stats", timeout=10)
                except OSError:
                    stats = ""
                summary = summarize(nighthawk)
                summary["duration_s"] = next(
                    (
                        float(str(r["execution_duration"]).rstrip("s"))
                        for r in nighthawk["results"]
                        if r.get("name") == "global" and "execution_duration" in r
                    ),
                    0.0,
                )
                if cpu0 is not None and cpu1 is not None and pool > 0:
                    # Utilization is service work over the allocation actually available
                    # to it: the antagonist burns inside the service cgroup, so its
                    # (exactly known) injection is subtracted from both sides.
                    cores = (cpu1 - cpu0) / 1e6 / (clock1 - clock0)
                    injected = (ant1 - ant0) / (clock1 - clock0)
                    summary["backend_cpu"] = {
                        "cores": round(cores, 2),
                        "antagonist_cores": round(injected, 2),
                        "pct_alloc": round(
                            100 * (cores - injected) / (pool - injected), 1
                        ),
                    }
                if stats:
                    (dest / "envoy_stats.txt").write_text(stats)
                (dest / "nighthawk.json").write_text(json.dumps(nighthawk, indent=2))
                (dest / "summary.json").write_text(json.dumps(summary, indent=2))
                cpu = summary.get("backend_cpu", {}).get("pct_alloc")
                warn = "  WARN <70%" if cpu is not None and cpu < 70 else ""
                print(f"rep {i + 1}/{reps}: {dest}  backend_cpu={cpu}% of alloc{warn}")
    print(f"=> {replicas} backends, {reps} rep(s) in {out_dir}")


def main():
    ap = argparse.ArgumentParser(description="k3s bench driver")
    sub = ap.add_subparsers(dest="cmd", required=True)
    builder = sub.add_parser("build", help="build + load the images into k3s")
    builder.add_argument("--tag", default=TAG)
    builder.add_argument(
        "--push", action="store_true", help="push to the testbed registry"
    )
    runner = sub.add_parser("run", help="apply, drive Nighthawk, collect")
    runner.add_argument("--policy", default="prequal")
    runner.add_argument("--profile", default="realistic")
    runner.add_argument("--reps", type=int, default=1)
    runner.add_argument(
        "--image-tag", default=TAG, help="registry sha tag from `build --push`"
    )
    runner.add_argument("--rps", type=int, default=4000, help="aggregate offered rps")
    runner.add_argument("--duration", type=int, default=60, help="seconds per rep")
    runner.add_argument(
        "--antagonist-seed",
        type=int,
        help="run the seeded CPU antagonist for the span of the reps",
    )
    sub.add_parser("down", help="delete the namespace")
    args = ap.parse_args()

    if args.cmd == "build":
        build(args.tag, args.push)
    elif args.cmd == "run":
        run(args, render_nighthawk(args.rps, args.duration))
    else:
        sh("kubectl", "delete", "namespace", NS, "--ignore-not-found")


if __name__ == "__main__":
    main()
