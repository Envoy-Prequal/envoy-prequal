# Probe-responder demo

Minimal one-sidecar demo of `libprequal_responder.so`: shows the probe payload (`{"rif","latency_us"}`) tracking requests-in-flight and recent latency as load is applied.

## Topology

```
client ──► :3100 (envoy data listener)  ── responder filter ──► node :3001
       ──► :8180 (envoy probe listener) ── responder filter ── /probe → JSON
       ──► :9911 (envoy admin / stats)
```

Single Envoy process, two HTTP listeners, one shared responder-filter state. The data listener increments RIF on `on_request_headers` and records a latency sample on `on_stream_complete`; the probe listener short-circuits with `send_response` and reports the current RIF + median latency over the last 10 ms window.

## Prerequisites

- Docker + Compose v2
- `target/release/libprequal_responder.so` (auto-built by `run.sh` on first
  invocation, or whenever any file under `crates/` or `Cargo.{toml,lock}` is
  newer than the existing `.so`).

## Run

```bash
cd demo
./run.sh
```

The script:

1. Rebuilds `libprequal_responder.so` via the workspace `builder` service if
   missing or stale. Skip with `SKIP_BUILD=1`; force with `REBUILD=1`.
2. Builds + boots the `responder` container (cached after first run).
3. Waits for the probe listener to come up.
4. Hits `/probe` cold (expect `rif=0, latency_us=0`).
5. Sends 6 sequential `/work` requests to seed the latency window.
6. Bursts `$CONCURRENCY` (default 32) concurrent `/work` while polling `/probe`
   as fast as possible. You will see `rif` climb from 0 to 32, hold while the
   worker pool drains, and fall back to 0. `latency_us` reports the median of
   completions inside the sample window — it alternates between a real value
   and 0 as completions cluster and then the window empties.
7. Prints the responder's Envoy stats (`prequal_responder_{rif,probes,samples,probe_handle_us}`).
8. Tears the stack down on exit (trap).

Tuneables (env vars):

| Var | Default | Meaning |
|-----|---------|---------|
| `CONCURRENCY` | 32 | Parallel `/work` requests in the burst |
| `WARM_REQUESTS` | 6 | Sequential warmup `/work` calls |
| `SAMPLE_DURATION` | 3 | Max seconds to keep polling `/probe` |
| `SKIP_BUILD` | 0 | `1` = never invoke the builder (errors if `.so` missing) |
| `REBUILD` | 0 | `1` = always rebuild, even if `.so` is up-to-date |

### Changing test parameters

Override any tuneable by prefixing the invocation. Examples:

```bash
# Heavier burst, longer sampling window
CONCURRENCY=128 SAMPLE_DURATION=10 ./run.sh

# Skip warmup phase
WARM_REQUESTS=0 ./run.sh

# Force a rebuild before running
REBUILD=1 ./run.sh

# Reuse existing .so, skip the rebuild check
SKIP_BUILD=1 ./run.sh
```

Persist across invocations with `export CONCURRENCY=64` in your shell.

Per-request work cost is set by the upstream service env vars in [demo/compose.yaml](compose.yaml) — edit and re-run:

| Var | Default | Meaning |
|-----|---------|---------|
| `WORKER_POOL_SIZE` | 4 | Concurrent workers in upstream service (controls saturation point) |
| `HASH_CALCULATIONS` | 5_000_000 | CPU work per request (mean) |
| `HASH_CALCULATIONS_SD` | 500_000 | CPU work stddev |
| `RANDOM_ARRAY_ACCESSES` | 500 | Memory-access work per request (mean) |
| `RANDOM_ARRAY_ACCESSES_SD` | 100 | Memory-access work stddev |
| `IO_OPERATIONS` | 20 | Simulated I/O ops per request (mean) |
| `IO_OPERATIONS_SD` | 4 | I/O stddev |

Lower `WORKER_POOL_SIZE` or raise the work knobs to push RIF higher and latency longer under the same `CONCURRENCY`.

## Endpoints (while the stack is up)

- `curl http://localhost:3100/work` — data path through responder filter
- `curl --http2-prior-knowledge http://localhost:8180/probe` — probe payload
- `curl http://localhost:9911/stats/prometheus | grep prequal_responder` — stats
