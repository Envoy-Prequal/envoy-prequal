#!/usr/bin/env bash
# Full Prequal-LB demo driver.
#   1. Rebuilds both .so modules if missing or source is newer
#      (skip with SKIP_BUILD=1; force with REBUILD=1).
#   2. Boots one ingress Envoy (libprequal.so) + 3 responder-sidecar backends
#      with skewed CPU cost (two fast/cold, one slow/hot).
#   3. Probe every backend before load — rif near 0.
#   4. Applies sustained load through the ingress while sampling each backend's
#      /probe, so you watch the slow backend run hotter (higher rif/latency).
#   5. Tallies which backend served each /work request — the LB should send
#      proportionally fewer to the slow/hot replica.
#   6. Prints the ingress LB's selection/pool stats, then tears down.
set -euo pipefail

cd "$(dirname "$0")"

INGRESS=http://localhost:10000/work
LB_STATS=http://localhost:9901/stats/prometheus
# Per-backend probe listeners (host ports from compose.yaml).
declare -A PROBES=(
  [fast-a]=http://localhost:8181/probe
  [fast-b]=http://localhost:8182/probe
  [slow]=http://localhost:8183/probe
)

LOAD_RPS=${LOAD_RPS:-120}
LOAD_DURATION=${LOAD_DURATION:-12}
LOAD_BATCH=${LOAD_BATCH:-12}
TALLY_REQUESTS=${TALLY_REQUESTS:-300}
TALLY_CONCURRENCY=${TALLY_CONCURRENCY:-16}
SKIP_BUILD=${SKIP_BUILD:-0}
REBUILD=${REBUILD:-0}

SO_LB=../target/release/libprequal.so
SO_RESPONDER=../target/release/libprequal_responder.so

# GET one backend's probe payload (HTTP/2 h2c).
probe() {
  curl -fsS --max-time 2 --http2-prior-knowledge "$1"
}

# Print every backend's probe payload on one line.
probe_all() {
  local name
  for name in fast-a fast-b slow; do
    printf '  %-7s ' "$name:"
    probe "${PROBES[$name]}" 2>/dev/null || printf '(no response)'
    echo
  done
}

# Fires $rps requests/sec at $url for $duration secs, batched.
# Bash sleep granularity is millisecond-ish; batching keeps wall-clock pacing honest.
load_gen() {
  local rps=$1 duration=$2 url=$3 batch=$4
  local interval
  interval=$(awk "BEGIN{printf \"%.4f\", $batch / $rps}")
  local end_ts=$(( $(date +%s) + duration ))
  while [ "$(date +%s)" -lt "$end_ts" ]; do
    for _ in $(seq 1 "$batch"); do
      curl -fsS --max-time 5 "$url" -o /dev/null 2>/dev/null &
    done
    sleep "$interval"
  done
  wait
}

# Returns 0 if either .so is missing or any tracked source/manifest is newer.
needs_build() {
  [ "$REBUILD" = "1" ] && return 0
  [ ! -f "$SO_LB" ] || [ ! -f "$SO_RESPONDER" ] && return 0
  local newer
  newer=$(find ../crates ../Cargo.toml ../Cargo.lock -newer "$SO_LB" -print -quit 2>/dev/null)
  [ -n "$newer" ]
}

build_so() {
  echo "--- rebuilding libprequal.so + libprequal_responder.so via builder service ---"
  docker compose --profile build run --rm builder cargo build --release
}

# Ready when the ingress serves /work and every backend answers /probe.
wait_ready() {
  local name ok
  for _ in $(seq 1 90); do
    if curl -fsS --max-time 2 "$INGRESS" -o /dev/null 2>&1; then
      ok=1
      for name in fast-a fast-b slow; do
        probe "${PROBES[$name]}" >/dev/null 2>&1 || ok=0
      done
      [ "$ok" = 1 ] && return 0
    fi
    sleep 0.5
  done
  echo "stack never became ready" >&2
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
  if [ ! -f "$SO_LB" ] || [ ! -f "$SO_RESPONDER" ]; then
    echo "$SO_LB / $SO_RESPONDER missing and SKIP_BUILD=1 — cannot proceed" >&2
    exit 1
  fi
elif needs_build; then
  build_so
else
  echo "--- .so modules up to date; skipping rebuild ---"
fi

echo "--- starting stack (ingress + 3 backends) ---"
docker compose up -d --build

echo "--- waiting for ingress + all backends ---"
wait_ready
echo "stack up"

echo
echo "--- initial probe of every backend (rif near 0 before load) ---"
probe_all

echo
echo "--- sustained load through ingress: ${LOAD_RPS} rps for ${LOAD_DURATION}s ---"
echo "    watch 'slow' run hotter (higher rif / latency_us) than 'fast-*':"
load_gen "$LOAD_RPS" "$LOAD_DURATION" "$INGRESS" "$LOAD_BATCH" &
load_pid=$!
load_end=$(( $(date +%s) + LOAD_DURATION ))
while kill -0 "$load_pid" 2>/dev/null && [ "$(date +%s)" -lt "$load_end" ]; do
  echo "  probes @ $(date +%H:%M:%S):"
  probe_all
  sleep 2
done
wait "$load_pid" 2>/dev/null || true

echo
echo "--- selection tally: ${TALLY_REQUESTS} /work via ingress (concurrency ${TALLY_CONCURRENCY}) ---"
tally_file=$(mktemp)
# Fire TALLY_REQUESTS copies of the URL through xargs (-n1 = one per curl,
# -P = parallel). Each /work response is JSON without a trailing newline, so
# `-w '\n'` separates them; otherwise parallel responses concatenate into one
# line and only the last hostname survives the extraction.
yes "$INGRESS" | head -n "$TALLY_REQUESTS" \
  | xargs -P "$TALLY_CONCURRENCY" -n1 curl -fsS --max-time 10 -w '\n' \
  | sed -n 's/.*"hostname":"\([^"]*\)".*/\1/p' > "$tally_file" || true

echo "requests served per backend (fewer to the hot 'slow' replica = LB working):"
sort "$tally_file" | uniq -c | sort -rn | sed 's/^/  /'
rm -f "$tally_file"

echo
# Envoy flushes counters/histograms on a ~5s interval; wait one cycle.
echo "--- waiting 6s for ingress stats flush ---"
sleep 6
echo "--- ingress LB stats (prequal_lb_*) ---"
curl -fsS "$LB_STATS" 2>/dev/null \
  | grep -E 'prequal_lb_(select_selected|select_hcl|select_random_fallback|pool_size|rif_threshold)' \
  | sed 's/^/  /' || true
