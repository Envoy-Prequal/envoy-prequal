# Installing prequal as an Envoy dynamic module

`prequal-bench` ships two Rust [Envoy dynamic modules](https://github.com/envoyproxy/envoy/tree/main/source/extensions/dynamic_modules). A dynamic module is a `cdylib` (`.so`) that Envoy `dlopen`s at startup — no recompiling Envoy, no WASM sandbox overhead. This guide covers building the modules and loading them into vanilla Envoy and into Envoy-based service meshes.

## What this repo produces

| Artifact | Crate | Envoy extension point | Where it runs |
|----------|-------|-----------------------|----------------|
| `libprequal.so` | [`crates/lb`](crates/lb) | `envoy.load_balancing_policies.dynamic_modules` (cluster LB policy) | The **ingress / front proxy** that load-balances across backends |
| `libprequal_responder.so` | [`crates/responder`](crates/responder) | `envoy.extensions.filters.http.dynamic_modules` (HTTP filter) | A **per-backend sidecar** Envoy, in front of each app replica |

The two halves work together: the responder sidecar tracks requests-in-flight and recent latency and exposes them on a `GET /probe` endpoint; the LB policy probes those endpoints and uses the [Prequal](https://arxiv.org/abs/2312.10172) signal to pick a host. You can deploy them independently, but the LB policy only has signal to act on if backends run the responder.

---

## Compatibility — read this first

Dynamic modules are **not** version-portable. Three things must line up or Envoy fails to load the module (or, worse, crashes):

1. **Envoy version / ABI.** The SDK is pinned in [`Cargo.toml`](Cargo.toml) to a specific Envoy tag:
   ```toml
   envoy-proxy-dynamic-modules-rust-sdk = { git = "https://github.com/envoyproxy/envoy.git", tag = "v1.38.0" }
   ```
   The `.so` must be loaded into an Envoy built from the **same** tag (`envoyproxy/envoy:contrib-v1.38.0` here). To target a different Envoy, change the SDK `tag` to match and rebuild. The dynamic-modules ABI has no cross-version stability guarantee.

2. **An Envoy build with dynamic modules compiled in.** This is a build-time flag. The upstream `envoyproxy/envoy:contrib-*` and `envoyproxy/envoy-distroless-*` images include it; some vendored/minimal builds strip it. Verify with:
   ```bash
   envoy --version
   # then check the extension is registered:
   envoy --help 2>&1 | grep -i dynamic_modules   # or inspect /config_dump for the extension
   ```
   If your mesh ships its own Envoy (Istio's `pilot-agent`/proxyv2, Cilium, etc.), confirm dynamic modules are enabled in *that* build before going further.

3. **libc / OS match.** The `.so` links against the glibc of the machine it was built on. Envoy's official images are Debian **bookworm**-based, so this repo builds the module inside `rust:1-bookworm` ([`builder/Dockerfile`](builder/Dockerfile)) to match. Building on a newer/older glibc (or on musl/Alpine) and loading into a bookworm Envoy will fail at `dlopen` with a symbol-version error. **Build on the same base OS as your Envoy image.**

> Rule of thumb: pin the Envoy tag, build the `.so` in a container whose base OS matches your Envoy image, ship the two together.

---

## 1. Build the modules

### Via the builder container (recommended — guarantees the glibc match)

```bash
docker compose --profile build run --rm --build builder
```

Outputs `target/release/libprequal.so` and `target/release/libprequal_responder.so`.

### Native (only if your toolchain glibc matches your Envoy image)

```bash
cargo build --release
```

Requires `clang`/`libclang` (the SDK uses bindgen). See [`builder/Dockerfile`](builder/Dockerfile) for the exact toolchain.

### Targeting a different Envoy version

1. Set the SDK `tag` in [`Cargo.toml`](Cargo.toml) to your Envoy release tag.
2. Change the builder/runtime base image to the matching Envoy image and its OS.
3. Rebuild. Run the smoke test in [Verify](#5-verify) before trusting it in production.

---

## 2. Load into vanilla Envoy

Two steps for each side: put the `.so` somewhere on the search path, then reference it by name in config.

### Tell Envoy where the modules live

Envoy resolves a module named `foo` to `libfoo.so` under the directory in the `ENVOY_DYNAMIC_MODULES_SEARCH_PATH` environment variable. The config refers to the module by its **bare name** — no `lib` prefix, no `.so` suffix.

```bash
export ENVOY_DYNAMIC_MODULES_SEARCH_PATH=/envoy/extensions
# copy libprequal.so / libprequal_responder.so into that directory
```

In Docker, bind-mount the `.so` and set the env var (see [`compose.yaml`](compose.yaml) for a working example):

```yaml
environment:
  ENVOY_DYNAMIC_MODULES_SEARCH_PATH: /envoy/extensions
volumes:
  - ./target/release/libprequal.so:/envoy/extensions/libprequal.so:ro
```

### Ingress side — the LB policy (`libprequal.so`)

Set the cluster's load-balancing policy to the dynamic module. Reference config: [`envoy/cds.yaml`](envoy/cds.yaml).

```yaml
clusters:
  - name: backend
    type: STRICT_DNS          # or EDS / LOGICAL_DNS — host list must be resolvable
    connect_timeout: 1s
    load_balancing_policy:
      policies:
        - typed_extension_config:
            name: envoy.load_balancing_policies.dynamic_modules
            typed_config:
              "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.dynamic_modules.v3.DynamicModulesLoadBalancerConfig
              dynamic_module_config:
                name: prequal          # resolves to libprequal.so
              lb_policy_name: prequal
    # load_assignment / EDS as usual
```

**LB tuning is delivered out-of-band, not in this config block.** Envoy strips custom-typed `Any` payloads from `lb_policy_config`, so the module reads its parameters from a JSON file instead. Mount [`envoy/prequal.json`](envoy/prequal.json) at `/etc/envoy/prequal.json` (override the path with `PREQUAL_CONFIG_PATH`):

```json
{ "q_rif": 0.75, "probe_rate": 2.0, "pool_size": 16, "max_age_ms": 100, "b_reuse": 2.0, "r_remove": 0.5 }
```

All fields are optional and fall back to paper-recommended defaults; an unknown field rejects the whole file (defaults are used, with a line on stderr). The file is read **once at LB init** — restart Envoy to apply a change. Field meanings are documented in the main [README](README.md#lb-config).

### Backend side — the responder filter (`libprequal_responder.so`)

Put the filter in the HTTP filter chain of each backend sidecar, ahead of the router. Reference config: [`envoy/responder.yaml`](envoy/responder.yaml). The sidecar needs **two listeners** sharing one filter instance — a data listener that proxies to the app and a probe listener that answers `GET /probe`:

```yaml
http_filters:
  - name: prequal_responder
    typed_config:
      "@type": type.googleapis.com/envoy.extensions.filters.http.dynamic_modules.v3.DynamicModuleFilter
      dynamic_module_config:
        name: prequal_responder        # resolves to libprequal_responder.so
      filter_name: prequal_responder
  - name: envoy.filters.http.router
    typed_config:
      "@type": type.googleapis.com/envoy.extensions.filters.http.router.v3.Router
```

The probe listener must speak HTTP/2 h2c (the LB probes over h2c). Copy the listener/cluster layout from [`envoy/responder.yaml`](envoy/responder.yaml) verbatim and change only the upstream address. The filter registers four stats (`prequal_responder_{rif,probes,samples,probe_handle_us}`) on the Envoy admin endpoint.

For a minimal single-sidecar walkthrough of just the responder, see [`demo/`](demo/README.md).

---

## 3. Install into a service mesh

Any mesh whose **data plane is Envoy** can host these modules. The recipe is always the same three moves; only the delivery mechanism differs per mesh:

1. **Get the `.so` onto the proxy's filesystem.** Either bake it into a custom proxy image (`FROM <mesh-proxy-image>; COPY libprequal*.so /envoy/extensions/`) or copy it in at pod start with an `initContainer` writing to a shared `emptyDir` volume.
2. **Set `ENVOY_DYNAMIC_MODULES_SEARCH_PATH`** on the proxy container to that directory.
3. **Patch the generated Envoy config** through the mesh's CRDs — the responder filter onto backend inbound listeners, the LB policy onto the relevant cluster.

### Istio

Mount the `.so` (custom proxy image or `initContainer` + `sidecar.istio.io/userVolume` annotations), then patch config with `EnvoyFilter`:

- **Responder filter** — `applyTo: HTTP_FILTER`, `context: SIDECAR_INBOUND`, `INSERT_BEFORE` `envoy.filters.http.router`, with the `DynamicModuleFilter` typed_config above. The extra probe listener can be added with a second `EnvoyFilter` patch (`applyTo: LISTENER`).
- **LB policy** — `applyTo: CLUSTER`, `MERGE` the `load_balancing_policy` block. (Note: Istio's `DestinationRule` LB settings won't express a dynamic-module policy, so this has to go through `EnvoyFilter`.)

Confirm Istio's `proxyv2` build has dynamic modules enabled before relying on this; if not, build a custom proxy image from an Envoy that does.

### Other Envoy-based meshes / gateways

Same pattern, different escape hatch for raw Envoy config:

| Mesh / gateway | How to inject raw Envoy config |
|----------------|--------------------------------|
| **Kuma / Kong Mesh** | `MeshProxyPatch` (formerly `ProxyTemplate` modifications) |
| **Consul service mesh** | `EnvoyExtensions` / proxy `escape-hatch` overrides on `ProxyDefaults` / `ServiceDefaults` |
| **Gloo Edge / Gloo Gateway** | `httpFilters` and cluster overrides on the `Gateway` / `Upstream` CRDs |
| **Envoy Gateway** | `EnvoyPatchPolicy` (must be explicitly enabled) |
| **Contour** | Limited raw-config support; usually needs a custom Envoy `DaemonSet` config |

In every case you still own getting the `.so` into the proxy image/volume and setting the search-path env var — the CRD only edits config, it can't ship a binary.

---

## 4. What can and cannot host this

| Proxy | Supported? | Why |
|-------|-----------|-----|
| Envoy (vanilla / front-proxy / sidecar) | ✅ | Native dynamic-modules ABI |
| Istio, Kuma, Consul, Gloo, Envoy Gateway, Contour, Emissary | ✅ | Envoy data plane underneath |
| Cilium service mesh | ⚠️ | Uses an embedded Envoy — only if that build enables dynamic modules |
| **NGINX, HAProxy, Traefik, Caddy, Pingora** | ❌ | Different process/ABI. Dynamic modules are Envoy-specific. Would require a full port to that proxy's own extension system (nginx dynamic modules, HAProxy SPOA, etc.) |

There is nothing Envoy-version-agnostic here: a `.so` built for `v1.38.0` will not load into `v1.37` or `v1.39`. Ship a module build per Envoy version you support.

---

## 5. Verify

With the stack up (`docker compose --profile bench --profile grafana up -d --build`, or your mesh equivalent):

```bash
# Data path through the ingress LB
curl http://localhost:10000/work

# Probe endpoint on a backend sidecar (h2c)
curl --http2-prior-knowledge http://localhost:8080/probe
# → {"rif":<u32>,"latency_us":<u32>}

# Responder stats prove the filter loaded
curl -s http://localhost:9901/stats/prometheus | grep prequal_responder
```

If `/probe` returns a payload and `prequal_responder_*` stats exist, the responder loaded. If the LB module loaded, Envoy boots without a `dynamic module ... not found` error and ingress traffic is distributed.

---

## 6. Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| `Failed to load dynamic module` / `cannot open shared object file` | `.so` not on `ENVOY_DYNAMIC_MODULES_SEARCH_PATH`, or name mismatch | Module `foo` must be `libfoo.so` in the search dir; config name is `foo` (no `lib`, no `.so`) |
| `undefined symbol` / `version 'GLIBC_2.xx' not found` at boot | Built against a different glibc than the Envoy image | Rebuild in a container whose base OS matches the Envoy image (bookworm here) |
| Envoy rejects the extension / unknown type URL | Envoy build lacks dynamic-modules support, or version skew | Use an Envoy built with dynamic modules at the **same** tag as the SDK pin |
| LB ignores `prequal.json` settings | File unreadable, has an unknown field, or edited after boot | Check the stderr line; fix JSON; restart Envoy (config is read once at init) |
| `/probe` hangs or 404s | Probe listener not h2c, or filter not in that listener's chain | Mirror [`envoy/responder.yaml`](envoy/responder.yaml): h2c on the probe listener, filter before the router |

---

## See also

- [README.md](README.md) — architecture, ports, wire format, full LB-config reference
- [demo/README.md](demo/README.md) — single-sidecar responder demo
- Envoy dynamic modules: <https://github.com/envoyproxy/envoy/tree/main/source/extensions/dynamic_modules>
- Rust SDK: <https://github.com/envoyproxy/envoy/tree/main/source/extensions/dynamic_modules/sdk/rust>
