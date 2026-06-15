# Installing the prequal LB module into your Envoy

`libprequal.so` is a Rust [Envoy dynamic module](https://github.com/envoyproxy/envoy/tree/main/source/extensions/dynamic_modules) implementing the [Prequal](https://arxiv.org/abs/2312.10172) load-balancing policy. Envoy `dlopen`s it at startup — no Envoy recompile. It installs on the **ingress** Envoy that balances across your backends; your backends/middleware answer its load probes (contract below).

> The build also produces `libprequal_responder.so` — that's the probe-answering sidecar filter used by this repo's own test stack. If your middleware already implements the probe contract, you don't need it.

## Compatibility

Dynamic modules are not version-portable. Three things must match:

1. **Envoy version.** The SDK is pinned in [Cargo.toml](Cargo.toml) to tag `v1.38.0`. The `.so` only loads into an Envoy built from the **same** tag. Different Envoy version → change the `tag` in Cargo.toml and rebuild.
2. **Dynamic modules compiled in.** Build-time flag. Upstream `envoyproxy/envoy:contrib-*` images have it; minimal/vendored builds may not.
3. **Same glibc.** Official Envoy images are Debian **bookworm**; this repo builds in `rust:1-bookworm` to match. Mismatched glibc fails at `dlopen`.

## 1. Build

```bash
docker compose --profile build run --rm --build builder
```

Outputs `target/release/libprequal.so`.

## 2. Install

Copy the `.so` somewhere on the proxy's filesystem and point Envoy at the directory:

```bash
export ENVOY_DYNAMIC_MODULES_SEARCH_PATH=/envoy/extensions
# place libprequal.so in that directory
```

Then set the LB policy on the cluster (config refers to the module by bare name — `prequal`, no `lib`/`.so`; full working example: [envoy/cds.yaml](envoy/cds.yaml)):

```yaml
load_balancing_policy:
  policies:
    - typed_extension_config:
        name: envoy.load_balancing_policies.dynamic_modules
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.load_balancing_policies.dynamic_modules.v3.DynamicModulesLoadBalancerConfig
          dynamic_module_config:
            name: prequal
          lb_policy_name: prequal
```

### Tuning

Parameters live in a JSON file, not the config block above (Envoy strips custom payloads from `lb_policy_config`). Mount [envoy/prequal.json](envoy/prequal.json) at `/etc/envoy/prequal.json`, or set `PREQUAL_CONFIG_PATH` to another path:

```json
{ "q_rif": 0.75, "probe_rate": 2.0, "pool_size": 16, "max_age_ms": 100, "b_reuse": 2.0, "r_remove": 0.5 }
```

All fields optional; defaults are the paper-recommended values. An unknown field rejects the whole file (defaults used, one line on stderr). Read **once at startup** — restart Envoy to apply changes. Field reference: [README](README.md#lb-config).

## 3. What the module sends your backends

The LB probes backends at the **same address and port as data traffic** (the cluster's endpoint addresses), over **plaintext HTTP/2 (h2c, prior knowledge — no TLS)**:

- `POST /grpc.health.v1.Health/Check`
- Headers: `content-type: application/grpc`, `te: trailers`, `grpc-timeout: 200m`, `user-agent: Envoy/HC`, `x-rpc-caller: prequal-prober`, `x-rpc-encoding: proto`, `x-rpc-service: <cluster name>`
- Body: one gRPC frame of `HealthCheckRequest{ service: "<cluster name>" }`

Expected response: HTTP 200 with

```
load: q=<requests-in-flight>,l=<latency_us>
```

in the **initial response headers** (preferred — short-circuits immediately) or in the trailers. The response body and `grpc-status` are not inspected. A non-200 status or a missing/malformed `load` header counts as a failed probe.

Probe volume is `probe_rate` × request rate (default 2 probes per request), spread across randomly chosen backends.

### Open integration questions (for confirmation, against Claude hallucinations)

Points in the contract that need confirmation from whoever owns the probe-answering side:

1. **TLS.** The prober speaks **h2c plaintext only** — there is no TLS support today. If your backends only accept TLS, probes cannot reach them (and per the note in §4, the policy degrades silently to random selection). Confirm your probe listener accepts prior-knowledge h2c, or TLS support has to be added to the prober first.
2. **`load` placement: headers vs. trailers.** Both work, but they are not equivalent. Header-borne load is read immediately; trailer-borne load makes the prober drain the full response body first, and a server slow to send trailers can push the probe past its 200 ms budget — counting as a failure and evicting the pooled connection. Put `load` in the **initial response headers** unless there's a hard reason not to.
3. **Service-name semantics.** The prober fills `HealthCheckRequest.service` and `x-rpc-service` with the **Envoy cluster name** as configured on the ingress. If your middleware validates this against its own service registry, confirm what string it expects — a mismatch on a validating responder fails every probe.

## 4. Verify

- Envoy boots without a `dynamic module ... not found` error → module loaded.
- Traffic distributes across backends per the Prequal signal.

**Note:** if probes fail (wrong port, TLS-only backends, missing `load` header), the policy degrades **silently** to random host selection — traffic still flows, so verify your backends actually see the probes.

## Troubleshooting

| Symptom | Fix |
|---------|-----|
| `Failed to load dynamic module` / `cannot open shared object file` | `libprequal.so` must be under `ENVOY_DYNAMIC_MODULES_SEARCH_PATH`; config name is `prequal` (no `lib`/`.so`) |
| `undefined symbol` / `GLIBC_2.xx not found` at boot | glibc mismatch — rebuild on the same base OS as your Envoy image |
| Unknown type URL / extension rejected | Envoy build lacks dynamic modules, or version differs from the SDK pin |
| Settings in `prequal.json` ignored | File unreadable or has an unknown field (defaults used, line on stderr); read once — restart Envoy |
| Selection looks random | Probes failing silently — check backends receive `/grpc.health.v1.Health/Check` over h2c and answer with the `load` header |
