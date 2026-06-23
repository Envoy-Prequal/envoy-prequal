# Prequal LB demo

Self-contained demonstration of the **whole** Prequal loop: one ingress Envoy running `libprequal.so` in front of three responder-sidecar backends with deliberately skewed CPU cost. The LB probes each backend's `/probe` signal and steers traffic toward the colder (lighter) replicas — you watch the hot replica run hotter *and* receive fewer requests.

> For the LB algorithm itself, see the [top-level README](../README.md#how-prequal-works).
> For the backend image and its workload knobs, see [service/README.md](../service/README.md).

## Topology

```mermaid
flowchart LR
    client([run.sh]) -->|":10000 /work"| ingress

    subgraph ig[ingress Envoy]
        ingress[libprequal.so]
    end

    subgraph fa[backend fast-a · light CPU]
        ra[responder.so] --> na[node :3001]
    end
    subgraph fb[backend fast-b · light CPU]
        rb[responder.so] --> nb[node :3001]
    end
    subgraph sl[backend slow · ~4x CPU]
        rs[responder.so] --> ns[node :3001]
    end

    ingress -->|":3000 data"| ra & rb & rs
    ingress -. "GET /probe" .-> ra & rb & rs

    client -. ":8181 /probe" .-> ra
    client -. ":8182 /probe" .-> rb
    client -. ":8183 /probe" .-> rs
```

All three backends share the `service` network alias, so the ingress Envoy's STRICT_DNS cluster discovers them all and load-balances across them with the Prequal policy. Each backend also exposes its probe listener on a distinct host port so the demo can show each replica's live signal. `slow` does ~4× the per-request CPU work of `fast-a`/`fast-b`, so under the same offered load it accumulates higher RIF and latency — exactly the signal Prequal routes away from.

## Prerequisites

- Docker + Compose v2
- `target/release/libprequal.so` **and** `target/release/libprequal_responder.so` — both are auto-built by `run.sh` (via the bundled `builder` service) when missing or when anything under `crates/` or `Cargo.{toml,lock}` is newer.

## Run

```bash
cd demo
./run.sh
```

The script:

1. **Builds** both `.so` modules via the `builder` service if missing or stale (`SKIP_BUILD=1` to never build, `REBUILD=1` to force).
2. **Boots** the ingress LB + three backends, and waits until `/work` and every `/probe` answer.
3. **Initial probe** of every backend before load — `rif` near 0 (a backend may already show a `latency_us` sample from the readiness check's traffic).
4. **Sustained load** through the ingress (`LOAD_RPS` for `LOAD_DURATION`s) while printing each backend's probe every 2 s. `slow` climbs to a higher `rif` / `latency_us` than `fast-*`.
5. **Selection tally** — fires `TALLY_REQUESTS` `/work` calls through the ingress and counts the serving backend (from each response's `hostname`). The hot `slow` replica should serve noticeably fewer than the two cold ones.
6. **LB stats** — prints the ingress `prequal_lb_*` selection/pool stats, then tears the stack down (trap on exit). `random_fallback` should be a small fraction of `hcl` — see [Load pacing and `random_fallback`](#load-pacing-and-random_fallback).

### Tuneables (env vars)

| Var | Default | Meaning |
|-----|---------|---------|
| `LOAD_RPS` | 120 | Requests/sec during the load-watching phase |
| `LOAD_DURATION` | 12 | Seconds of sustained load |
| `LOAD_BATCH` | 4 | Requests fired per pacer tick; pacer then sleeps `LOAD_BATCH / LOAD_RPS`s. Smaller = smoother pacing, warmer probe pool, fewer `random_fallback`s (see below) |
| `TALLY_REQUESTS` | 300 | `/work` requests in the selection tally |
| `TALLY_CONCURRENCY` | 16 | Parallel requests in the tally |
| `SKIP_BUILD` | 0 | `1` = never invoke the builder (errors if a `.so` is missing) |
| `REBUILD` | 0 | `1` = always rebuild, even if the `.so` files are up to date |

```bash
# Sharper skew signal: more load, bigger tally
LOAD_RPS=250 TALLY_REQUESTS=600 ./run.sh

# Reuse existing .so, skip the rebuild check
SKIP_BUILD=1 ./run.sh
```

### Reading the output: tally vs LB stats

The script prints two different per-replica counts and they will not match — that is expected.

**Selection tally** (`--- selection tally ---`) counts only phase 3: the final `TALLY_REQUESTS` burst fired at steady state after the LB has warmed its probe pool. It reflects near-steady-state routing behaviour and is the cleanest signal for "did the LB steer away from `slow`?".

**LB stats** (`--- ingress LB stats ---`) read Prometheus counters that are cumulative over the whole process lifetime and cover all three phases:

| Phase | Requests |
|-------|----------|
| `wait_ready` readiness pokes | ~10–15 |
| Sustained load phase | nominal `LOAD_RPS × LOAD_DURATION` but bash overhead (subshell spawn, `date +%s` 1-second granularity) delivers ~70–80 % — e.g. 120 rps × 12 s = 1440 nominal → ~1000–1170 actual |
| Tally | `TALLY_REQUESTS` |

`selects_total = hcl + rand` exactly: every `choose_host()` increments exactly one branch, so the sum accounts for every routed `/work` with no double-counting.

PReQuaL's own probe RPCs are a **separate code path** and do **not** increment these counters.

Because the denominators differ, compare **per-replica percentages** across the two sections rather than absolute counts. The per-replica lines in the LB stats section include a `(P%)` column for this reason.

### Load pacing and `random_fallback`

PReQuaL's probe pool is fed *lazily*: probes piggyback on real `/work` queries (the
LB sends `probe_rate` probes per `choose_host`). When the pool holds fewer than 2
fresh probes the LB can't run HCL and falls back to **uniform random** — counted as
`random_fallback` in the stats. Probes also expire after `max_age_ms` (100 ms by
default in [prequal.json](../envoy/prequal.json)).

So the *pacer*, not the LB config, drives the fallback rate in this testbed. The
pacer fires `LOAD_BATCH` requests then sleeps `LOAD_BATCH / LOAD_RPS`s. At the old
default (`LOAD_BATCH=12`, `LOAD_RPS=120`) that sleep was **100 ms — equal to
`max_age_ms`**, so the pool fully drained between every burst and each batch
restarted cold. Result: ~65 % of selects were `random_fallback`.

Dropping to `LOAD_BATCH=4` makes the inter-batch gap ~33 ms (well under
`max_age_ms`), so probes survive between bursts and the pool stays populated.
Same LB params, fallback drops from ~65 % to a few percent (≈50 / 1450 selects
in a typical run); HCL still steers traffic away from the hot `slow` replica.
Keep `LOAD_BATCH / LOAD_RPS` comfortably below `max_age_ms` if you re-tune either.

### Changing the skew

Per-request work cost lives in [compose.yaml](compose.yaml) (`HASH_CALCULATIONS` and its `_SD` per backend). Widen the gap between `backend_slow` and the `fast-*` backends, or lower `WORKER_POOL_SIZE`, to push RIF higher and make the routing skew more pronounced. Full list of workload knobs: [service/README.md](../service/README.md).

## Endpoints (while the stack is up)

- `curl http://localhost:10000/work` — request through the LB (response includes `hostname`)
- `curl -i --http2-prior-knowledge http://localhost:8181/probe` — `fast-a` probe signal, in the `x-prequal-rif` / `x-prequal-latency-us` response headers (8182 = `fast-b`, 8183 = `slow`)
- `curl http://localhost:9901/stats/prometheus | grep prequal_lb` — ingress LB stats
