"""Python port of the Node/Express benchmark service (see ../service/app.ts).

Faithful reimplementation of the same work model and HTTP surface so the only
variable vs the Node service is the runtime (CPython, no JIT). Served by gunicorn
with WORKER_POOL_SIZE sync worker processes — the analogue of Node's Piscina pool
of WORKER_POOL_SIZE worker threads: at most that many requests do CPU work at once,
the rest queue. Each container is pinned to one core, so the workers time-slice it
exactly as the Node worker threads did.

Endpoints (identical paths/shape to the Node service):
  GET /healthz -> "ok"
  GET /stats   -> json (per-worker counters; informational only, not used by the bench)
  GET /work    -> samples work counts, runs hash+io+array work, returns json
"""
import json
import math
import os
import random
import time

PORT = int(os.environ.get("PORT", "3001"))
HOSTNAME = os.environ.get("HOSTNAME", "")
HASH_CALCULATIONS = int(os.environ.get("HASH_CALCULATIONS", "0"))
HASH_CALCULATIONS_SD = int(os.environ.get("HASH_CALCULATIONS_SD", "0"))
IO_OPERATIONS = int(os.environ.get("IO_OPERATIONS", "0"))
IO_OPERATIONS_SD = int(os.environ.get("IO_OPERATIONS_SD", "0"))
RANDOM_ARRAY_ACCESSES = int(os.environ.get("RANDOM_ARRAY_ACCESSES", "0"))
RANDOM_ARRAY_ACCESSES_SD = int(os.environ.get("RANDOM_ARRAY_ACCESSES_SD", "0"))

WORK_FILE = os.path.join(os.environ.get("WORK_IO_DIR", "/tmp"), "io-work.txt")
ARRAY_SIZE = 10 * 1024 * 1024  # 10 MiB, matches the Node Uint8Array
MASK = 0xFFFFFFFF

_inflight = 0
_total = 0


def _normal_sample(mean, sd):
    if sd <= 0:
        return mean
    # Box-Muller, same as the Node service.
    u1 = max(2.220446049250313e-16, random.random())
    u2 = random.random()
    z0 = math.sqrt(-2.0 * math.log(u1)) * math.cos(2.0 * math.pi * u2)
    return mean + z0 * sd


def _sample_count(mean, sd):
    return max(0, round(_normal_sample(mean, sd)))


def _hash_calculations(count):
    # Mirrors service/work/hash_calculations.ts: x = ((x ^ imul(x|1, 0x85ebca6b)) >>> 0) + 1
    # over uint32. The exact value sequence is irrelevant; the loop's CPU cost is the point.
    if count <= 0:
        return
    x = 0
    k = 0x85ebca6b
    for _ in range(count):
        x = (((x ^ (((x | 1) * k) & MASK)) & MASK) + 1) & MASK
    return x


def _random_array_accesses(count):
    # Mirrors service/work/random_array_accesses.ts: fresh 10 MiB buffer per call,
    # `count` random byte increments. The per-request allocation is intentional.
    if count <= 0:
        return
    arr = bytearray(ARRAY_SIZE)
    for _ in range(count):
        i = random.randrange(ARRAY_SIZE)
        arr[i] = (arr[i] + 1) & 0xFF


def _io_operations(count):
    if count <= 0:
        return
    for _ in range(count):
        payload = "ts=%d\n" % int(time.time() * 1000)
        with open(WORK_FILE, "w") as f:
            f.write(payload)
        with open(WORK_FILE, "r") as f:
            f.read()


def _do_work():
    global _inflight, _total
    _inflight += 1
    _total += 1
    started = time.monotonic()
    h = _sample_count(HASH_CALCULATIONS, HASH_CALCULATIONS_SD)
    io = _sample_count(IO_OPERATIONS, IO_OPERATIONS_SD)
    arr = _sample_count(RANDOM_ARRAY_ACCESSES, RANDOM_ARRAY_ACCESSES_SD)
    _hash_calculations(h)
    _io_operations(io)
    _random_array_accesses(arr)
    _inflight -= 1
    return {
        "hostname": HOSTNAME,
        "hash_calculations": h,
        "io_operations": io,
        "random_array_accesses": arr,
        "latency_ms": (time.monotonic() - started) * 1000.0,
    }


def _json(start_response, obj, status="200 OK"):
    body = json.dumps(obj).encode()
    start_response(status, [("Content-Type", "application/json"), ("Content-Length", str(len(body)))])
    return [body]


def application(environ, start_response):
    path = environ.get("PATH_INFO", "")
    if path == "/healthz":
        body = b"ok"
        start_response("200 OK", [("Content-Type", "text/plain"), ("Content-Length", "2")])
        return [body]
    if path == "/stats":
        return _json(start_response, {
            "hostname": HOSTNAME, "inflight": _inflight, "total_requests": _total,
            "workload": {
                "hash_calculations": HASH_CALCULATIONS, "hash_calculations_sd": HASH_CALCULATIONS_SD,
                "io_operations": IO_OPERATIONS, "io_operations_sd": IO_OPERATIONS_SD,
                "random_array_accesses": RANDOM_ARRAY_ACCESSES, "random_array_accesses_sd": RANDOM_ARRAY_ACCESSES_SD,
            },
        })
    if path == "/work":
        return _json(start_response, _do_work())
    start_response("404 Not Found", [("Content-Length", "0")])
    return [b""]
