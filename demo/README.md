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
6. **LB stats** — prints the ingress `prequal_lb_*` selection/pool stats, then tears the stack down (trap on exit).

### Tuneables (env vars)

| Var | Default | Meaning |
|-----|---------|---------|
| `LOAD_RPS` | 120 | Requests/sec during the load-watching phase |
| `LOAD_DURATION` | 12 | Seconds of sustained load |
| `LOAD_BATCH` | 12 | Batch size for the pacer |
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

### Changing the skew

Per-request work cost lives in [compose.yaml](compose.yaml) (`HASH_CALCULATIONS` and its `_SD` per backend). Widen the gap between `backend_slow` and the `fast-*` backends, or lower `WORKER_POOL_SIZE`, to push RIF higher and make the routing skew more pronounced. Full list of workload knobs: [service/README.md](../service/README.md).

## Endpoints (while the stack is up)

- `curl http://localhost:10000/work` — request through the LB (response includes `hostname`)
- `curl --http2-prior-knowledge http://localhost:8181/probe` — `fast-a` probe signal (8182 = `fast-b`, 8183 = `slow`)
- `curl http://localhost:9901/stats/prometheus | grep prequal_lb` — ingress LB stats
