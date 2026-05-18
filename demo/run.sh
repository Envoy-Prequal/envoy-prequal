#!/usr/bin/env bash
# Probe-responder demo driver.
#   1. Rebuilds libprequal_responder.so if missing or source is newer
#      (skip with SKIP_BUILD=1; force with REBUILD=1).
#   2. Boots single sidecar (envoy + responder filter + node service).
#   3. Hits /probe on cold state — expect rif=0, latency_us=0.
#   4. Warms latency window with sequential /work.
#   5. Bursts CONCURRENCY concurrent /work, samples /probe in tight loop during burst.
#   6. Sustains realistic load: STRESS_RPS work + PROBE_RPS probes concurrent.
#   7. Drains, prints final probe and responder stats (waits for envoy flush).
#   8. Tears down.
set -euo pipefail

cd "$(dirname "$0")"

DATA=http://localhost:3100/work
PROBE=http://localhost:8180/probe
STATS=http://localhost:9911/stats/prometheus
WARM_REQUESTS=${WARM_REQUESTS:-6}
CONCURRENCY=${CONCURRENCY:-32}
SAMPLE_DURATION=${SAMPLE_DURATION:-3}
STRESS_RPS=${STRESS_RPS:-100}
STRESS_RPS_2=${STRESS_RPS_2:-250}
PROBE_RPS=${PROBE_RPS:-10}
STRESS_DURATION=${STRESS_DURATION:-10}
STRESS_BATCH=${STRESS_BATCH:-10}
STRESS_BATCH_2=${STRESS_BATCH_2:-25}
PROBE_BATCH=${PROBE_BATCH:-2}
SKIP_BUILD=${SKIP_BUILD:-0}
REBUILD=${REBUILD:-0}
SO_PATH=../target/release/libprequal_responder.so

probe() {
  curl -fsS --http2-prior-knowledge "$PROBE"
}

# Fires $rps requests/sec at $url for $duration secs, batched.
# Bash sleep granularity is millisecond-ish; batching keeps wall-clock pacing honest.
load_gen() {
  local rps=$1 duration=$2 url=$3 batch=$4 curl_args=${5:-}
  local interval
  interval=$(awk "BEGIN{printf \"%.4f\", $batch / $rps}")
  local end_ts=$(( $(date +%s) + duration ))
  while [ "$(date +%s)" -lt "$end_ts" ]; do
    for _ in $(seq 1 "$batch"); do
      # shellcheck disable=SC2086
      curl -fsS --max-time 1.5 $curl_args "$url" -o /dev/null 2>/dev/null &
    done
    sleep "$interval"
  done
  wait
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

run_stress_phase() {
  local rps=$1 batch=$2
  echo
  echo "--- stress: ${rps} rps /work + ${PROBE_RPS} rps /probe, ${STRESS_DURATION}s ---"
  load_gen "$rps" "$STRESS_DURATION" "$DATA" "$batch" &
  local work_pid=$!
  load_gen "$PROBE_RPS" "$STRESS_DURATION" "$PROBE" "$PROBE_BATCH" "--http2-prior-knowledge" &
  local probe_pid=$!

  # Print one live probe per second so operator sees liveness without flood.
  local sample_end=$(( $(date +%s) + STRESS_DURATION ))
  while kill -0 "$work_pid" 2>/dev/null && [ "$(date +%s)" -lt "$sample_end" ]; do
    echo -n "  live probe: "; probe; echo
    sleep 1
  done

  wait "$work_pid" 2>/dev/null || true
  wait "$probe_pid" 2>/dev/null || true
  echo "--- stress done: ~$(( rps * STRESS_DURATION )) /work + ~$(( PROBE_RPS * STRESS_DURATION )) /probe fired ---"
}

run_stress_phase "$STRESS_RPS" "$STRESS_BATCH"
run_stress_phase "$STRESS_RPS_2" "$STRESS_BATCH_2"

echo
echo "--- drained probe (rif=0; latency_us = median over the responder's sample window, or 0 if empty) ---"
probe; echo

echo
# Envoy flushes histograms on a 5s interval; wait one cycle so probe_handle_us
# shows accumulated percentiles instead of "No recorded values".
echo "--- waiting 6s for envoy stats flush ---"
sleep 6
echo "--- envoy responder stats (admin /stats; histograms show percentiles) ---"
curl -fsS http://localhost:9911/stats | grep prequal_responder | awk '
  /probe_handle_us/ {
    out = ""; rest = $0
    while (match(rest, /[0-9]+\.[0-9]+/)) {
      out = out substr(rest, 1, RSTART-1) sprintf("%.2f", substr(rest, RSTART, RLENGTH) + 0)
      rest = substr(rest, RSTART + RLENGTH)
    }
    print out rest; next
  }
  { print }
' || true
