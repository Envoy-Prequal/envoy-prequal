# prequal

A custom Envoy load-balancing policy written in Rust as an Envoy [dynamic module](https://github.com/envoyproxy/envoy/tree/main/source/extensions/dynamic_modules). The policy is compiled to `libprequal.so` and mounted into the Envoy container at runtime.

## Architecture

```
curl → envoy:10000 → service (N replicas)
              ↑           ↓
              └───────────┘  (each replica re-enters Envoy via depth param)
```

- **Envoy** (`envoyproxy/envoy:v1.38.0`) — reverse proxy using the Rust `.so` for host selection
- **service** — Node.js app that adds simulated latency and fans out to more replicas when `depth > 0`
- **Prometheus** — scrapes Envoy admin stats every 5 s (`localhost:9090`)
- **Grafana** — pre-provisioned dashboard with Envoy latency histograms (`localhost:3000`, `admin`/`admin`)

## Build

```bash
cargo build --release
# produces target/release/libprequal.so, mounted by docker-compose.yml
```

## Run

```bash
# Set replica count (default 10 in .env)
docker compose up --build --scale service=$SERVICE_COUNT

# Drive traffic; depth controls fan-out hops
curl "http://localhost:10000/work?depth=3"
```

## Benchmark

Compares `prequal` against built-in Envoy policies. Nighthawk runs via Docker (`envoyproxy/nighthawk-dev:latest`) — no local install needed.

```bash
# Run a single policy (choices: prequal, round_robin, least_request, random)
python bench/run.py --policy prequal --replicas 8 --rps 200 --duration 30

# Compare saved results
python bench/compare.py
```

Key flags for `run.py`:

| Flag | Default | Description |
|---|---|---|
| `--policy` | required | LB policy to test |
| `--replicas` | 8 | Service replica count |
| `--rps` | 200 | Requests per second |
| `--slow-probability` | 0.0 | Fraction of slow replicas (tests LB behavior under heterogeneous latency) |
| `--slow-latency-ms` | 200 | Latency of slow replicas |

Results are saved to `bench/results/`.
