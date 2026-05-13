# prequal-bench

Envoy load-balancing testbed implementing the [Prequal](https://arxiv.org/abs/2312.10172) probe-responder signal as an Envoy [dynamic module](https://github.com/envoyproxy/envoy/tree/main/source/extensions/dynamic_modules).

## Architecture

```
nighthawk → envoy:10000 ─── libmy_lb.so (LB policy) ───┐
                                                         ▼ :3000 (data)
                                          ┌─── light_fast_sidecar ──── light_fast (app.js :3001)
                                          ├─── light_slow_sidecar ──── light_slow
                                          ├─── heavy_fast_sidecar ──── heavy_fast
                                          ├─── heavy_slow_sidecar ──── heavy_slow
                                          └─── heavy_long_sidecar ──── heavy_long

LB prober → sidecar:8080/probe  (HTTP/2 h2c)
```

- **`envoy`** — ingress LB on `:10000`, uses `libmy_lb.so` for host selection
- **`*_sidecar`** — per-backend Envoy sidecar running `libprequal_responder.so`; intercepts data traffic on `:3000`, serves probe signal on `:8080`
- **`*` (backends)** — Node.js app with simulated CPU + sleep latency, internal port `:3001`
- **Prometheus** — scrapes Envoy admin stats every 5 s (`localhost:9090`)
- **Grafana** — pre-provisioned dashboard (`localhost:3000`, `admin`/`admin`)

### Ports

| Port | Role |
|------|------|
| `:10000` | Envoy ingress (external traffic entry) |
| `:9901` | Envoy admin / stats |
| `:3000` | Sidecar data listener → app.js; also Grafana UI |
| `:8080` | Sidecar probe listener (HTTP/2 h2c, `GET /probe`) |
| `:3001` | app.js, internal only |

### Probe wire format

```
GET /probe HTTP/2  →  {"rif":<u32>,"latency_us":<u32>}
```

`rif` — requests-in-flight at probe time (excluding probe itself).  
`latency_us` — median of recent completions in 10 ms window filtered to ±1 RIF; `0` means no signal.

## Crates

| Crate | Output | Role |
|-------|--------|------|
| `crates/lb` | `libmy_lb.so` | LB host-selection policy (currently round-robin stub) |
| `crates/responder` | `libprequal_responder.so` | Sidecar HTTP filter: RIF tracking + probe response |
| `crates/common` | — | Shared `ProbePayload` type |

## Prerequisites

- Docker with Compose v2 (`docker compose`)
- Python 3 (for benchmarking)

## Build

The Rust dynamic modules must be compiled before the stack can run. A builder container handles cross-compilation to match Envoy's glibc:

```bash
docker compose run --rm --build my-lb-builder
```

Produces `target/release/libmy_lb.so` and `target/release/libprequal_responder.so`, which are bind-mounted into the Envoy containers at runtime.

For native builds (only if your toolchain's glibc matches the Envoy image):

```bash
cargo build --release
```

## Run

After building the `.so` files:

```bash
docker compose up -d --build        # start all containers
curl http://localhost:10000/work     # send a data request through the LB
curl --http2-prior-knowledge http://localhost:8080/probe   # query probe signal on one sidecar
docker compose logs -f envoy        # tail ingress logs
docker compose down -v              # stop and remove volumes
```

Grafana dashboard: `http://localhost:3000` (`admin` / `admin`).  
Envoy admin / stats: `http://localhost:9901`.

## Benchmark

`bench/run.py` is self-contained — it builds the Rust modules, starts the stack, waits for the cluster to stabilize, runs Nighthawk, saves results, then tears everything down. No prior build or `compose up` needed.

```bash
python bench/run.py
```

Results land in `bench/results/<UTC-timestamp>/`:

| File | Contents |
|------|----------|
| `nighthawk.json` | Raw Nighthawk output |
| `envoy_stats.txt` | Envoy admin `/stats` snapshot |
| `compose.yml` | Resolved Compose config used for this run |
| `envoy.yaml` | Envoy config used for this run |
| `summary.json` | p50/p95/p99/p999 latency + counters |

Compare two or more saved runs:

```bash
python bench/compare.py
```

### Backend profiles

Five heterogeneous profiles, one replica each:

| Profile | CPU | Sleep |
|---------|-----|-------|
| `light_fast` | 1 ms | 5 ± 5 ms |
| `light_slow` | 1 ms | 200 ± 40 ms |
| `heavy_fast` | 20 ms | — |
| `heavy_slow` | 50 ms | 150 ± 30 ms |
| `heavy_long` | 200 ms | — |

To adjust replica count per profile, edit `deploy.replicas` on the corresponding `*_sidecar` service in `compose.yaml`.
