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
| `:3200` | Tempo query API (Grafana Tempo datasource) |
| `:4317` / `:4318` | OTel Collector OTLP ingest (gRPC / HTTP) |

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
| `probe_rate` | float | `2.0` | Probe requests per incoming request |
| `pool_size` | integer | `16` | Max probe responses retained in pool |
| `max_age_ms` | integer | `100` | Max age of a pool entry in milliseconds |
| `b_reuse` | float | `2.0` | Per-probe reuse budget |
| `r_remove` | float | `0.5` | Per-query eviction rate |
| `tracing_enabled` | bool | `false` | Emit a `prequal.choose_host` decision span per request via OTLP/HTTP (off by default — protects the N6 baseline) |

### Tracing

Per-request tracing complements the aggregate Prometheus metrics: it lets you open a single slow request and see exactly which backend the LB chose and *why*. The backbone (Tempo + OpenTelemetry Collector) starts with the `grafana` profile, so `bench/run.py` brings it up automatically.

- **Envoy** (ingress + backend sidecars) emits spans over OTLP/gRPC to the collector, which **tail-samples** them — keeps slow (`>50 ms`) and error traces plus a 5% baseline — into **Tempo**.
- The **LB** exports a `prequal.choose_host` span over OTLP/HTTP carrying the decision: rule (`hcl` / `random_fallback`), hot/cold class, chosen replica + its probe-reported RIF/latency, and pool occupancy. **Off by default**; enable with `"tracing_enabled": true` in `envoy/prequal.json` and restart envoy.

The LB span is a *separate* trace (the LB SDK can't read Envoy's trace id), so it is **correlated by `x-request-id`**: find the slow request in its Envoy trace, copy the `x_request_id` attribute, and search Tempo for the `prequal-lb` span with the same id. The LB-span pipeline is **not** sampled, so every decision span survives. Export endpoint is `OTEL_EXPORTER_OTLP_ENDPOINT` (default `http://otel-collector:4318`).

View traces in Grafana → **Explore** → **Tempo** (`http://localhost:3000`).

For a clean **N6** overhead baseline, `python bench/run.py --no-tracing` omits the Envoy tracer from the generated config; combine with `tracing_enabled` to measure three states (no tracer / Envoy-only / Envoy + LB span).

## Benchmark

`bench/run.py` is self-contained — it builds the Rust modules, starts the stack, waits for the cluster to stabilize, runs Nighthawk, saves results, then tears everything down. No prior build or `compose up` needed.

```bash
python bench/run.py --policy prequal --profile realistic
```

Available `--policy` values: `prequal`, `round_robin`, `least_request`, `random`, `peak_ewma`.  
Available `--profile` values: `realistic`, `one-of-each`.

Results land in `bench/results/<policy>-<profile>-<UTC-timestamp>/`:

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

Profiles are defined in `compose.yaml`. Each backend mixes three workload knobs (mean ± SD):

| Knob | Meaning |
|------|---------|
| `HASH_CALCULATIONS` | CPU-bound xorshift loop iterations |
| `RANDOM_ARRAY_ACCESSES` | Random reads/writes into a 10 MiB buffer (memory-bound) |
| `IO_OPERATIONS` | Synchronous read/write cycles against a tmp file (IO-bound) |

The `realistic` profile mixes `fast` (5×), `medium` (3×), `slow` (2×) replicas. The `one-of-each` profile spins up one of each pure-CPU / RAM / IO fast & slow variant. Edit `deploy.replicas` on a service in `compose.yaml` to change the mix; set to `0` to omit.
