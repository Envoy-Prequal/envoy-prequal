# prequal-bench

Envoy load-balancing testbed implementing the [Prequal](https://arxiv.org/abs/2312.10172) probe-responder signal as an Envoy [dynamic module](https://github.com/envoyproxy/envoy/tree/main/source/extensions/dynamic_modules).

## Architecture

```
nighthawk → envoy:10000 ─── libprequal.so (LB policy) ───┐
                                                         ▼ :3000 (data)
                                          ┌─── *_sidecar ──── service replica (app.ts :3001)
                                          ├─── *_sidecar ──── service replica
                                          └─── …

LB prober → sidecar:8080/probe  (HTTP/2 h2c)
```

- **`envoy`** — ingress LB on `:10000`, uses `libprequal.so` for host selection
- **`*_sidecar`** — per-backend Envoy sidecar running `libprequal_responder.so`; intercepts data traffic on `:3000`, serves probe signal on `:8080`
- **service replicas** — Node/TypeScript app with parametrized hash / random-array / IO workload, internal port `:3001`
- **Prometheus** — scrapes Envoy admin stats every 5 s (`localhost:9090`)
- **Grafana** — pre-provisioned dashboard (`localhost:3000`, `admin`/`admin`)

### Ports

| Port | Role |
|------|------|
| `:10000` | Envoy ingress (external traffic entry) |
| `:9901` | Envoy admin / stats |
| `:8080` | Sidecar probe listener (HTTP/2 h2c, `GET /probe`) |
| `:3000` | Sidecar data listener → service; also Grafana UI |
| `:3001` | service, internal only |

### Probe wire format

```
GET /probe HTTP/2  →  {"rif":<u32>,"latency_us":<u32>}
```

`rif` — requests-in-flight at probe time (excluding probe itself).  
`latency_us` — median of recent completions in 10 ms window filtered to ±1 RIF; `0` means no signal.

## Crates

| Crate | Output | Role |
|-------|--------|------|
| `crates/lb` | `libprequal.so` | LB host-selection policy (currently round-robin stub) |
| `crates/responder` | `libprequal_responder.so` | Sidecar HTTP filter: RIF tracking + probe response |
| `crates/common` | — | Shared `ProbePayload` type |

## Prerequisites

- Docker with Compose v2 (`docker compose`)
- Python 3 (for benchmarking)

## Build

The Rust dynamic modules must be compiled before the stack can run. A builder container handles cross-compilation to match Envoy's glibc:

```bash
docker compose --profile build run --rm --build builder
```

Produces `target/release/libprequal.so` and `target/release/libprequal_responder.so`, which are bind-mounted into the Envoy containers at runtime.

For native builds (only if your toolchain's glibc matches the Envoy image):

```bash
cargo build --release
```

### Observability-free variant

Both crates expose an `observability` Cargo feature (on by default). Disabling it
compiles out every Envoy stat, the periodic metric-commit FFI flush, per-request
and per-probe latency timing, and probe-stat recording, leaving the load-balancing
decisions byte-for-byte identical. Use it to measure observability overhead:

```bash
cargo build --release -p prequal-lb -p prequal-responder --no-default-features
```

Build the two cdylib packages explicitly (not the whole workspace): the `bench`
crate depends on `prequal-lb` with default features and would otherwise re-enable
the stat code via feature unification. With the feature off, `prequal_lb_*` and
`prequal_responder_*` stats are gone and Grafana/Prometheus panels simply receive
no data.

## Run

After building the `.so` files:

```bash
docker compose --profile bench --profile realistic up -d --build   # start stack
curl http://localhost:10000/work                                    # send a data request through the LB
curl --http2-prior-knowledge http://localhost:8080/probe            # query probe signal on one sidecar
docker compose logs -f envoy                                        # tail ingress logs
docker compose --profile "*" down -v                                # stop and remove volumes
```

Grafana dashboard: `http://localhost:3000` (`admin` / `admin`).  
Envoy admin / stats: `http://localhost:9901`.

### LB config

`PrequalLbConfig` is loaded once at LB init from `envoy/prequal.json` (mounted into the envoy container at `/etc/envoy/prequal.json`). Override the path via `PREQUAL_CONFIG_PATH`. To change a value, edit the JSON file and restart the envoy container. All fields are optional; omitted fields use the paper-recommended defaults below. Unknown fields cause the file to be rejected (defaults are used).

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `q_rif` | float | `0.75` | RIF quantile for hot/cold classification |
| `probe_rate` | float | `1.0` | Probe requests per incoming request |
| `pool_size` | integer | `16` | Max probe responses retained in pool |
| `max_age_ms` | integer | `500` | Max age of a pool entry in milliseconds |
| `b_reuse` | float | `2.0` | Per-probe reuse budget |
| `r_remove` | float | `0.5` | Per-query eviction rate |

## Benchmarking

The load-testing harness — synthetic backend fleet, Nighthawk load generation, the CPU
antagonist, and the policy-comparison driver — lives in a separate internal repo and is run
by the internal bench server (it benchmarks each commit; see the `run_bench` CI job). This
repo ships no harness code. The synthetic backend's per-request workload knobs
(`HASH_CALCULATIONS`, `RANDOM_ARRAY_ACCESSES`, `IO_OPERATIONS`) are set through the
`service/` env vars — see [service/README.md](service/README.md).
