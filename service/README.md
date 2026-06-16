# service

Backend pod image. Bundles **Node service** (synthetic workload) + **Envoy sidecar** (probe responder) in one container.

## Why bundled

Originally split: per-replica `network_mode: "service:sidecar_N"` sharing netns. Broke when scaling — Compose v2 resolves `service:X` to single container ID at config time, so `deploy.replicas: N` makes all N replicas target the same sidecar netns → port `:3001` bind collision.

Fix: one container runs both processes on `localhost`. Loopback replaces shared netns. `deploy.replicas` now works natively.

## Layout

```
service/
├── Dockerfile          # multi-stage: tsc build → envoy base + node 22 + tini
├── entrypoint.sh       # launches node + envoy, exits on first death
├── tsconfig.json
├── package.json        # express + piscina
├── app.ts              # HTTP server on :3001, /work /stats /healthz
├── worker_task.ts      # piscina worker entry
└── work/
    ├── hash_calculations.ts     # xorshift loop (CPU)
    ├── random_array_accesses.ts # 10 MiB buffer scans (RAM)
    └── io_operations.ts         # tmp file read/write (IO)
```

## Image build

Multi-stage:

1. **build**: `node:22-alpine`, runs `tsc` → `/app/dist`.
2. **runtime**: `envoyproxy/envoy:v1.38.2` (Ubuntu) + `nodejs` (NodeSource 22.x) + `tini` + `dist/`.

```bash
docker compose --profile realistic build   # or any profile that uses *_sidecar svc
```

Image tag: `service-base:latest`.

## Process model

`tini` (PID 1) → `entrypoint.sh` (bash) → `node` + `envoy` in background.

```bash
node /app/dist/app.js &
envoy -c "${ENVOY_CONFIG}" --log-level "${ENVOY_LOG_LEVEL:-info}" &
wait -n              # exits when either child dies
exit $?              # tini reaps survivor, Docker restarts pod
```

`#!/bin/bash` required — `wait -n` not in dash (Ubuntu `/bin/sh`).

## Ports (inside container)

| Port | Process | Role |
|------|---------|------|
| `:3000` | envoy | data listener → forwards to `127.0.0.1:3001` |
| `:8080` | envoy | probe listener (HTTP/2 h2c, `GET /probe`) |
| `:3001` | node | service HTTP (not exposed externally) |
| `:9901` | envoy | admin (loopback only) |

`service:3000` DNS alias resolves to all replicas via Compose default network — ingress envoy LBs across them.

## Env vars

| Var | Default | Meaning |
|-----|---------|---------|
| `PORT` | `3001` | node listen port |
| `WORKER_POOL_SIZE` | `10` | piscina threads |
| `HASH_CALCULATIONS` / `_SD` | `0` | xorshift iters per request (mean ± SD) |
| `RANDOM_ARRAY_ACCESSES` / `_SD` | `0` | random reads/writes into 10 MiB buf |
| `IO_OPERATIONS` / `_SD` | `0` | tmp-file read/write cycles |
| `ENVOY_CONFIG` | `/etc/envoy/responder.yaml` | sidecar config path |
| `ENVOY_LOG_LEVEL` | `info` | envoy log level |
| `ENVOY_DYNAMIC_MODULES_SEARCH_PATH` | `/envoy/extensions` | where `libprequal_responder.so` is mounted |

Workload counts sampled per-request via Box-Muller (normal), clamped ≥ 0.

## Volumes (mounted by compose)

- `./envoy/responder.yaml:/etc/envoy/responder.yaml:ro` — sidecar config
- `./target/release/libprequal_responder.so:/envoy/extensions/libprequal_responder.so:ro` — Rust dynamic module

## Endpoints

| Method | Path | Returns |
|--------|------|---------|
| GET | `/healthz` (node) | `ok` |
| GET | `/stats` (node) | inflight, total, workload config |
| GET | `/work` (node, via envoy `:3000`) | `{hostname, hash_calculations, io_operations, random_array_accesses, latency_ms}` |
| GET | `/probe` (envoy `:8080`, HTTP/2) | `{rif, latency_us}` from responder module |

## Smoke test

```bash
docker run --rm -d --name svc-test \
  -p 3030:3000 -p 8888:8080 \
  -v "$PWD/envoy/responder.yaml:/etc/envoy/responder.yaml:ro" \
  -v "$PWD/target/release/libprequal_responder.so:/envoy/extensions/libprequal_responder.so:ro" \
  -e HASH_CALCULATIONS=1000 \
  service-base:latest

curl localhost:3030/work
curl --http2-prior-knowledge localhost:8888/probe
docker exec svc-test ps -ef    # tini → bash → node + envoy

docker rm -f svc-test
```
