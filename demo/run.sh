#!/usr/bin/env bash
# Probe-responder demo driver.
#   1. Rebuilds libprequal_responder.so if missing or source is newer
#      (skip with SKIP_BUILD=1; force with REBUILD=1).
#   2. Boots single sidecar (envoy + responder filter + node service).
#   3. Hits /probe on cold state — expect rif=0, latency_us=0.
#   4. Warms latency window with sequential /work.
#   5. Bursts N concurrent /work, samples /probe in tight loop during burst.
#   6. Drains, prints final probe and responder stats.
#   7. Tears down.
set -euo pipefail

cd "$(dirname "$0")"

DATA=http://localhost:3100/work
PROBE=http://localhost:8180/probe
STATS=http://localhost:9911/stats/prometheus
CONCURRENCY=${CONCURRENCY:-32}
WARM_REQUESTS=${WARM_REQUESTS:-6}
SAMPLE_DURATION=${SAMPLE_DURATION:-3}
SKIP_BUILD=${SKIP_BUILD:-0}
REBUILD=${REBUILD:-0}
SO_PATH=../target/release/libprequal_responder.so

probe() {
  curl -fsS --http2-prior-knowledge "$PROBE"
}

# Returns 0 if the .so is missing or any tracked source/manifest is newer.
needs_build() {
  [ "$REBUILD" = "1" ] && return 0
  [ ! -f "$SO_PATH" ] && return 0
  local newer
  newer=$(find ../crates ../Cargo.toml ../Cargo.lock -newer "$SO_PATH" -print -quit 2>/dev/null)
  [ -n "$newer" ]
}

build_so() {
  echo "--- rebuilding libprequal_responder.so via builder service ---"
  (cd .. && docker compose --profile build run --rm builder \
    cargo build --release -p prequal-responder)
}

wait_ready() {
  for _ in $(seq 1 60); do
    if probe >/dev/null 2>&1; then return 0; fi
    sleep 0.5
  done
  echo "probe never became ready" >&2
  docker compose logs --tail 100 >&2 || true
  return 1
}

cleanup() {
  echo
  echo "--- tearing down ---"
  docker compose down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

if [ "$SKIP_BUILD" = "1" ]; then
  echo "--- SKIP_BUILD=1 set; skipping rebuild check ---"
  if [ ! -f "$SO_PATH" ]; then
    echo "$SO_PATH missing and SKIP_BUILD=1 — cannot proceed" >&2
    exit 1
  fi
elif needs_build; then
  build_so
else
  echo "--- $SO_PATH up to date; skipping rebuild ---"
fi

echo "--- starting stack ---"
docker compose up -d --build

echo "--- waiting for probe listener ---"
wait_ready
echo "probe listener up"

echo
echo "--- cold probe (expect rif=0, latency_us=0) ---"
probe; echo

echo
echo "--- warming sample window: $WARM_REQUESTS sequential /work, probe mid-flight ---"
for i in $(seq 1 "$WARM_REQUESTS"); do
  curl -fsS "$DATA" -o /dev/null &
  pid=$!
  sleep 0.005  # let req register with filter
  echo -n "warm $i (in-flight) probe: "; probe; echo
  wait "$pid"
done
echo "post-warm probe:"
probe; echo

echo
echo "--- bursting $CONCURRENCY concurrent /work, sampling probe for ${SAMPLE_DURATION}s ---"
# Launch burst as a background xargs (tight launch, no per-curl wait overhead).
seq 1 "$CONCURRENCY" | xargs -P "$CONCURRENCY" -I{} curl -fsS "$DATA" -o /dev/null &
burst_pid=$!

# Sample probe as fast as possible while burst alive (bounded by SAMPLE_DURATION).
end=$(( $(date +%s) + SAMPLE_DURATION ))
while kill -0 "$burst_pid" 2>/dev/null && [ "$(date +%s)" -lt "$end" ]; do
  probe; echo
done

wait "$burst_pid" 2>/dev/null || true

echo
echo "--- drained probe (rif=0; latency_us = median over the responder's sample window, or 0 if empty) ---"
probe; echo

echo
# Envoy flushes histograms on a 5s interval; wait one cycle so probe_handle_us
# shows accumulated percentiles instead of "No recorded values".
echo "--- waiting 6s for envoy stats flush ---"
sleep 6
echo "--- envoy responder stats (admin /stats; histograms show percentiles) ---"
curl -fsS http://localhost:9911/stats | grep prequal_responder || true
