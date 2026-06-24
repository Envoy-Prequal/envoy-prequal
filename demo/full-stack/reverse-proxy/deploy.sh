#!/usr/bin/env bash
# Minimal walkthrough: how to drop libprequal.so / libprequal_responder.so
# into an Envoy deployment. Covers:
#   1. Build the .so files
#   2. Cleanup of stale containers
#   3. Reverse-proxy deployment (one ingress LB + per-backend sidecar)
#   4. Wait for Envoy readiness
#   5. Verify endpoints (LB stats & responder probes)
#   6. Teardown instructions
#
# For the service-mesh deployment (both extensions in one Envoy), see
# mesh/deploy.sh — a single Envoy loading the merged mesh/mesh.yaml.
#
# Run from anywhere — paths are resolved relative to this script.
# Prerequisites: Docker + Compose v2, Envoy *contrib* image (required for
# dynamic-module LB policies).
set -euo pipefail

DEMO="$(cd "$(dirname "$0")" && pwd)"       # demo/full-stack/reverse-proxy/
REPO="$(cd "$DEMO/../../.." && pwd)"        # repo root

NETWORK=prequal-net
INGRESS=prequal-ingress
BACKEND=prequal-backend


# ─── 1. BUILD ────────────────────────────────────────────────────────────────
# Cross-compiles both modules against the glibc of the Envoy runtime image.
# Output: target/release/libprequal.so  (LB policy)
#         target/release/libprequal_responder.so  (probe responder filter)
docker compose -f "$REPO/demo/compose.yaml" --profile build run --rm builder


# ─── 2. CLEANUP (stale containers) ───────────────────────────────────────────
# Remove any leftover containers from a previous run so `docker run --name`
# doesn't fail with "name already in use".
docker rm -f "$INGRESS" "$BACKEND" 2>/dev/null || true
docker network rm "$NETWORK" 2>/dev/null || true

docker network create "$NETWORK"

# ─── 3. REVERSE-PROXY DEPLOYMENT ─────────────────────────────────────────────
# One ingress Envoy runs the LB policy. Each backend runs a responder sidecar.
#
# Key wiring on the ingress Envoy:
#   • ENVOY_DYNAMIC_MODULES_SEARCH_PATH  tells Envoy where to look for .so files
#   • libprequal.so is bind-mounted into that directory
#   • ingress.yaml references the module by name ("prequal") as a load_balancing_policy
#   • prequal.json is the optional tuning file (all fields have defaults)

docker run -d \
  --name "$INGRESS" \
  --network "$NETWORK" \
  -e ENVOY_DYNAMIC_MODULES_SEARCH_PATH=/envoy/extensions \
  -v "$REPO/target/release/libprequal.so:/envoy/extensions/libprequal.so:ro" \
  -v "$DEMO/ingress.yaml:/etc/envoy/envoy.yaml:ro" \
  -v "$REPO/envoy/prequal.json:/etc/envoy/prequal.json:ro" \
  -p 10000:10000 \
  -p 9901:9901 \
  envoyproxy/envoy:contrib-v1.38.0 \
  envoy -c /etc/envoy/envoy.yaml

# See ingress.yaml for the load_balancing_policy block that wires libprequal.so.

# Key wiring on each backend sidecar:
#   • libprequal_responder.so is bind-mounted
#   • sidecar.yaml inserts the HTTP filter, answering GET /probe with
#     x-prequal-rif and x-prequal-latency-us headers

docker run -d \
  --name "$BACKEND" \
  --network "$NETWORK" \
  --network-alias service \
  -e ENVOY_DYNAMIC_MODULES_SEARCH_PATH=/envoy/extensions \
  -v "$REPO/target/release/libprequal_responder.so:/envoy/extensions/libprequal_responder.so:ro" \
  -v "$DEMO/sidecar.yaml:/etc/envoy/responder.yaml:ro" \
  -p 3000:3000 \
  -p 9902:9901 \
  envoyproxy/envoy:contrib-v1.38.0 \
  envoy -c /etc/envoy/responder.yaml

# See sidecar.yaml for the http_filters block that wires libprequal_responder.so.

# For the service-mesh deployment (both extensions in a single Envoy, no
# dedicated ingress), see mesh/deploy.sh and mesh/mesh.yaml.


# ─── 4. WAIT FOR ENVOY ───────────────────────────────────────────────────────
# Poll the ingress admin /ready endpoint; Envoy sets it once all listeners are bound.
echo "Waiting for Ingress Envoy to become ready..."
for i in $(seq 1 30); do
  if curl -sf http://localhost:9901/ready > /dev/null 2>&1; then
    echo "Ingress Envoy ready (attempt $i)."
    break
  fi
  if [ "$i" -eq 30 ]; then
    echo "ERROR: Ingress Envoy did not become ready after 30 s." >&2
    docker logs "$INGRESS" >&2
    exit 1
  fi
  sleep 1
done

echo "Waiting for Backend Envoy to become ready..."
for i in $(seq 1 30); do
  if curl -sf http://localhost:9902/ready > /dev/null 2>&1; then
    echo "Backend Envoy ready (attempt $i)."
    break
  fi
  if [ "$i" -eq 30 ]; then
    echo "ERROR: Backend Envoy did not become ready after 30 s." >&2
    docker logs "$BACKEND" >&2
    exit 1
  fi
  sleep 1
done

# ─── 5. VERIFY ───────────────────────────────────────────────────────────────
# Hit a backend probe endpoint directly — should return the two headers:
#   x-prequal-rif: <N>
#   x-prequal-latency-us: <N>
curl -si http://localhost:3000/probe | grep -E "x-prequal|HTTP"

# Scrape LB stats from the ingress admin port:
curl -s http://localhost:9901/stats/prometheus | grep prequal_lb


# ─── TEARDOWN ────────────────────────────────────────────────────────────────
echo ""
echo "Containers '$INGRESS' and '$BACKEND' are running. Stop and remove them with:"
echo "  docker rm -f $INGRESS $BACKEND"
echo "  docker network rm $NETWORK"
