# Envoy Prequal Load Balancing

**Latency- AND load- aware load balancing for [Envoy](https://www.envoyproxy.io/), as a pair of [dynamic modules](https://github.com/envoyproxy/envoy/tree/main/source/extensions/dynamic_modules); an implementation of the [Prequal](https://arxiv.org/abs/2312.10172) probe-responder algorithm (Google, NSDI '24).**

---

## How Prequal works

In modern service meshes with heterogeneous hardware and/or unpredictable background noise, CPU utilization is a poor routing signal. **Prequal** abandons CPU metrics to focus on what actually minimizes tail latency: **requests-in-flight (RIF)** and **estimated recent latency**. It achieves this by extending the "power of *d* choices" with **asynchronous, reusable probes**.

The probe signal is a stable contract — two HTTP response headers ([`ProbePayload`](crates/common/src/lib.rs)) on a `200` answer to `GET /probe`, with an empty body:

```http
HTTP/1.1 200 OK
x-prequal-rif: 7
x-prequal-latency-us: 2310
```

- **`x-prequal-rif`** — requests in flight at the replica *right now* (the probe itself is never counted).
- **`x-prequal-latency-us`** — the responder's recent-latency estimate: the median of completed-request latencies whose arrival-RIF was within ±1 of the current RIF, over a **1 s sliding window**. Falls back to the median of all in-window samples when fewer than 3 match; `0` when there are no samples yet.

For each request the following happens:

1. `probe_rate` number of randomly-chosen healthy replicas are probed (on average; the fractional part is dithered), asynchronously and off the hot path, each with a short fixed timeout, and folds each answer into the pool. <!-- TODO: make the per-probe timeout configurable; currently fixed at 3 ms in crates/lb/src/prober.rs -->
2. A replica is selected by HCL (see paper):
   - `q_rif` is the quantile of recently-observed RIFs (`mean + z(q_rif)·σ` over a sliding window of `rif_distribution_window` samples). Replicas with `rif ≤ threshold` are cold, the rest hot.
   - If any cold replica exists → pick the cold one with the lowest latency.
   - If all are hot → pick the one with the lowest RIF.
   - If the pool holds fewer than 2 entries → fall back to uniform random.
3. Picked replica's RIF in the pool is incremented by 1, and its amount of uses left is decremented. Probe pool entries are evicted according to removal rate `r_remove`, alternating each time between oldest and worst by HCL.

```mermaid
sequenceDiagram
    participant C as Client
    participant LB as Envoy + libprequal.so
    participant P as Probe pool
    participant R as Replicas (libprequal_responder.so)
    C->>LB: request  (triggers both paths below)
    rect rgba(120, 170, 240, .25)
        Note over LB,R: Async probe path (off hot path)
        LB->>R: GET /probe  (× probe_rate, random replicas)
        R-->>LB: 200 + x-prequal-rif / x-prequal-latency-us headers
        LB->>P: insert / refresh (one entry per replica)
    end
    rect rgba(120, 200, 120, .5)
        Note over LB,R: Request dispatch (hot path)
        LB->>P: HCL select vs. RIF threshold
        P-->>LB: chosen replica
        LB->>R: forward request to chosen replica  (~network RTT)
    end
    R-->>C: response
```

The reuse budget `b_reuse` is derived according to formula: 
$$
b_{\text{reuse}} = \max\!\left(1,\;
\frac{1 + \delta_{\text{reuse}}}{\left(1 - \dfrac{n_{\text{pool}}}{n_{\text{replicas}}}\right) r_{\text{probe}} - r_{\text{remove}}}
\right)
$$

You tune $\delta_{\text{reuse}}$ with `reuse_delta`; the LB computes `b_reuse` and recomputes it when the replica count changes.

Field-by-field defaults are in [Configuration](#configuration); the source of truth for the algorithm is [`crates/lb/src/probe_pool.rs`](crates/lb/src/probe_pool.rs) and [`rif_distribution.rs`](crates/lb/src/rif_distribution.rs).

---

## Example deployment architectures

Two ways to place the modules. Both run the same `.so` files and the same probe contract; they differ only in where the responder lives.

### Reverse proxy

A dedicated ingress Envoy runs `libprequal.so` as a standalone reverse proxy in front of the fleet. Each backend runs its own responder proxy (`libprequal_responder.so`) ahead of the service.

```mermaid
flowchart LR
    client([client / load gen]) --> ingress

    subgraph ingress_node[ingress Envoy]
        ingress[libprequal.so<br/>LB policy]
    end

    subgraph backend1[backend]
        s1[libprequal_responder.so] --- a1[service]
    end
    subgraph backend2[backend]
        s2[libprequal_responder.so] --- a2[service]
    end
    subgraph backend3[backend]
        s3[libprequal_responder.so] --- a3[service]
    end

    ingress --> s1 & s2 & s3
    ingress -. "GET /probe" .-> s1 & s2 & s3
```

The ingress Envoy is the sole entry point for external traffic and discovers backends via DNS (STRICT_DNS on the `service` name). Each backend runs a responder in front of its service: the responder serves traffic and answers `GET /probe` on the same port the LB probes, while the service itself stays on a container-internal loopback the responder forwards to.

### Service mesh

No dedicated proxy. Every pod is identical: a sidecar Envoy carrying **both** extensions in front of its service. The `prequal` LB policy acts when the pod calls out; the `prequal_responder` filter answers when the pod is called. Any pod can be client or backend for any request.

```mermaid
%%{init: {'flowchart': {'curve': 'linear'}}}%%
flowchart LR
    subgraph podA[pod + Envoy]
        direction LR
        sA[service] --- eA[libprequal.so +<br/>libprequal_responder.so]
    end
    subgraph podB[pod + Envoy]
        direction LR
        eB[libprequal.so +<br/>libprequal_responder.so] --- sB[service]
    end

    eA <--> eB
    eA <-. "GET /probe" .-> eB
```

Each `sidecar ↔ sidecar` edge carries both request traffic and `GET /probe` — the LB policy on the caller's side, the responder filter on the callee's. Because the responder lives in a sidecar that's already in the path, Prequal adds **no extra network hop**: it's two extensions on proxies that already proxy every request. This is the preferred deployment (see [Integration & deployment](#integration--deployment)); backend discovery uses the mesh's own service registry instead of STRICT_DNS.

---

## Quickstart

The self-contained way to run Prequal end-to-end is the **demo** — an ingress LB in front of a few replicas:

```bash
cd demo/walkthrough
./run.sh
```

It builds both `.so` modules, boots the stack, and shows the LB steering traffic toward the colder replicas. See [demo/README.md](demo/README.md) for what it prints and the knobs.

> We have developed a full multi-replica benchmarking stack (Nighthawk load, CPU antagonist, policy comparison, Grafana), which is **not** in this repo — it lives in the harness, **benchmarker_backend** (see [Related components](#related-components)). This repo ships the modules, their configs, and the demo.

## Building `.so`'s

The dynamic modules must be compiled to match the glibc of the Envoy runtime image, so a builder container cross-compiles them. From the repo root (or via the demo's bundled `builder` service):

```bash
docker compose --profile build run --rm builder
```

This produces `target/release/libprequal.so` and `target/release/libprequal_responder.so`, which need to be bind-mounted into the Envoy containers at runtime. The builder image is just `rust:1-bookworm` + `clang` ([builder/Dockerfile](builder/Dockerfile)).

For a native build (only if your toolchain's glibc matches the Envoy image):

```bash
cargo build --release
```

## Configuration

`libprequal.so` loads its config **once at init** from a JSON file, and should be mounted at `/etc/envoy/prequal.json`, overridable via `PREQUAL_CONFIG_PATH` in env. All fields are optional; omitted fields take the defaults below. The file is parsed strictly: an unknown field, an out-of-range value, or a parse error is rejected and deliberately crashes Envoy on startup. To change a value, edit the JSON and restart the ingress Envoy.


| Field                     | Type            | Default | Meaning                                              |
| ------------------------- | --------------- | ------- | ---------------------------------------------------- |
| `q_rif`                   | float`0.0–1.0` | `0.6`  | RIF quantile for the hot/cold threshold              |
| `probe_rate`              | float`≥ 0`     | `2.0`   | Probes sent per incoming request                     |
| `pool_size`               | int`≥ 1`       | `16`    | Max probe entries retained in the pool               |
| `max_age_ms`              | int`≥ 1`       | `100`   | Max age of a pool entry (ms) before it expires       |
| `rif_distribution_window` | int`≥ 1`       | `100`   | Sliding-window size for the RIF-quantile estimate    |
| `r_remove`                | float`≥ 0`     | `0.5`   | Per-query pool eviction rate                         |
| `reuse_delta`             | float`≥ −1`   | `1.0`   | Probe-accumulation slack; feeds the derived`b_reuse` |


## Observability

Both modules export Envoy stats (scrapeable at `/stats/prometheus` on each admin port):

- **LB** (`prequal_lb_*`): `probes_sent|ok|failed|timeout` and `select_selected` (per-replica), `select_hcl{_hot,_cold}`, `select_random_fallback`, `pool_size{,_hot,_cold}`, `rif_threshold`, `evict_*`, and histograms `choose_host_latency_us`, `probe_rtt_us`.
- **Responder** (`prequal_responder_*`): `rif` (gauge), `probes`, `samples`, `probe_handle_us`.

(In Envoy's Prometheus output these custom stats are emitted with the `envoy_dynamicmodulescustom_` prefix, e.g. `envoy_dynamicmodulescustom_prequal_lb_select_hcl`.)

## Integration & deployment

**Bring your own probe source.** `libprequal.so` only needs *something* answering the probe contract (the `x-prequal-rif` and `x-prequal-latency-us` response headers on `GET /probe`). `libprequal_responder.so` is the reference producer, but any middleware, sidecar, or application that exposes that endpoint works. The responder is the easy path when your backends are plain HTTP servers; implement the contract directly if you already requests track in-flight and latency internally.

**If you already run a service mesh.** If an Envoy already sits on each node/pod, attach *both* extensions to the Envoys you have: the `prequal_responder` HTTP filter on the backend side and the `prequal` LB policy on the client side. No new network hop and effectively no added footprint — you are adding two extensions to a proxy that's already in the path. This is the preferred deployment.

<!-- TODO(report): once published, link the final report's overhead/latency section here. -->

## Kubernetes

[`deploy/`](deploy/) holds manifests for running the observability side in-cluster (namespace `prequal`): Prometheus + Grafana wired to the in-cluster scrape, with dashboards loaded from a `grafana-dashboards` ConfigMap. These target the internal bench server's testbed rather than a general-purpose install — adapt them to your cluster.

## Related components

This module ("envoy-prequal") is one repo in a larger benchmarking project. The others are internal and not yet published — links are placeholders for now.

- **benchmarker_backend** — the k3s load-testing harness: synthetic fleet, Nighthawk open-loop load, seeded CPU antagonists, and the policy-comparison driver. Owns the canonical full-stack `compose.yaml`; depends on this repo one-way (it builds and tests the modules).
  <!-- TODO(report): add public link when published. -->
- **benchmarker_frontend** — a small server that drives benchmarks remotely for reproducible runs. <!-- TODO(report): add public link when published. -->

## Development

Rust workspace, edition 2024 (see [`Cargo.toml`](Cargo.toml), [`rustfmt.toml`](rustfmt.toml)).

```bash
cargo test            # workspace unit tests (probe pool, RIF distribution, config, responder)
cargo clippy --all-targets --all-features
cargo +nightly fmt --all
```

CI ([`.gitlab-ci.yml`](.gitlab-ci.yml)) runs, with warnings denied: `clippy`, nightly `rustfmt`, `cargo audit`, `pip-audit`, `pylint`, `black`, `tsc --noEmit`, `npm audit`, an inclusive-language check (`woke`), `cargo test` with coverage, and `run_bench` (posts the commit to the bench server). [`pre-push.sh`](pre-push.sh) mirrors the fast checks locally.

## License

[Apache License 2.0](LICENSE).
