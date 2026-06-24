#!/usr/bin/env bash
# Service-mesh deployment: BOTH prequal extensions in a SINGLE Envoy process.
# The sidecar that *sends* a request uses libprequal.so (LB policy); the same
# Envoy *answers* inbound probes via libprequal_responder.so. One process, no
# extra network hop. mesh.yaml merges ../reverse-proxy/ingress.yaml + ../reverse-proxy/sidecar.yaml.
#
# Run from anywhere — paths are resolved relative to this script.
# Prerequisites: Docker + Compose v2, Envoy *contrib* image (required for
# dynamic-module LB policies).
set -euo pipefail

MESH="$(cd "$(dirname "$0")" && pwd)"      # demo/full-stack/mesh/
REPO="$(cd "$MESH/../../.." && pwd)"       # repo root

CONTAINER=prequal-mesh


# ─── 1. BUILD ────────────────────────────────────────────────────────────────
# Output: target/release/libprequal.so            (LB policy)
#         target/release/libprequal_responder.so  (probe responder filter)
docker compose -f "$REPO/demo/compose.yaml" --profile build run --rm builder


# ─── 2. CLEANUP (stale container) ────────────────────────────────────────────
# Remove any leftover container from a previous run so `docker run --name`
# doesn't fail with "name already in use".
docker rm -f "$CONTAINER" 2>/dev/null || true


# ─── 3. RUN ──────────────────────────────────────────────────────────────────
# A single Envoy loads BOTH .so files. mesh.yaml wires them in one config:
#   • outbound listener (:10000) → backend cluster, load-balanced by libprequal.so
#   • inbound  listener (:3000)  → libprequal_responder.so answers GET /probe
docker run -d \
  --name "$CONTAINER" \
  -e ENVOY_DYNAMIC_MODULES_SEARCH_PATH=/envoy/extensions \
  -v "$REPO/target/release/libprequal.so:/envoy/extensions/libprequal.so:ro" \
  -v "$REPO/target/release/libprequal_responder.so:/envoy/extensions/libprequal_responder.so:ro" \
  -v "$MESH/mesh.yaml:/etc/envoy/envoy.yaml:ro" \
  -v "$REPO/envoy/prequal.json:/etc/envoy/prequal.json:ro" \
  -p 10000:10000 \
  -p 3000:3000 \
  -p 9901:9901 \
  envoyproxy/envoy:contrib-v1.38.0 \
  envoy -c /etc/envoy/envoy.yaml


# ─── 4. WAIT FOR ENVOY ───────────────────────────────────────────────────────
# Poll the admin /ready endpoint; Envoy sets it once all listeners are bound.
echo "Waiting for Envoy to become ready..."
for i in $(seq 1 30); do
  if curl -sf http://localhost:9901/ready > /dev/null 2>&1; then
    echo "Envoy ready (attempt $i)."
    break
  fi
  if [ "$i" -eq 30 ]; then
    echo "ERROR: Envoy did not become ready after 30 s." >&2
    docker logs "$CONTAINER" >&2
    exit 1
  fi
  sleep 1
done


# ─── 5. VERIFY ───────────────────────────────────────────────────────────────
# Inbound probe endpoint — should return the two responder headers:
#   x-prequal-rif: <N>
#   x-prequal-latency-us: <N>
curl -si http://localhost:3000/probe | grep -E "x-prequal|HTTP"

# Outbound LB stats from the admin port:
curl -s http://localhost:9901/stats/prometheus | grep prequal_lb


# ─── TEARDOWN ────────────────────────────────────────────────────────────────
echo ""
echo "Container '$CONTAINER' is running. Stop and remove it with:"
echo "  docker rm -f $CONTAINER"
