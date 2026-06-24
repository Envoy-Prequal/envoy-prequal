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
LOAD_BATCH=${LOAD_BATCH:-4}
TALLY_REQUESTS=${TALLY_REQUESTS:-300}
TALLY_CONCURRENCY=${TALLY_CONCURRENCY:-16}
SKIP_BUILD=${SKIP_BUILD:-0}
REBUILD=${REBUILD:-0}

SO_LB=../../target/release/libprequal.so
SO_RESPONDER=../../target/release/libprequal_responder.so

# GET one backend's probe signal (HTTP/2 h2c). Values arrive as the
# x-prequal-rif / x-prequal-latency-us response headers, not a body.
probe() {
  local hdrs
  hdrs=$(curl -fsS --max-time 2 --http2-prior-knowledge -D - -o /dev/null "$1") || return 1
  awk 'BEGIN{IGNORECASE=1}
       /^x-prequal-rif:/        {gsub(/\r/,""); rif=$2}
       /^x-prequal-latency-us:/ {gsub(/\r/,""); lat=$2}
       END{printf "rif=%s latency_us=%s", rif, lat}' <<<"$hdrs"
}

# Print every backend's probe signal on one line.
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
  newer=$(find ../../crates ../../Cargo.toml ../../Cargo.lock -newer "$SO_LB" -print -quit 2>/dev/null)
  [ -n "$newer" ]
}

build_so() {
  echo "--- rebuilding libprequal.so + libprequal_responder.so via builder service ---"
  docker compose -f ../compose.yaml --profile build run --rm builder cargo build --release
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
  docker compose -f ../compose.yaml logs --tail 100 >&2 || true
  return 1
}

cleanup() {
  echo
  echo "--- tearing down ---"
  docker compose -f ../compose.yaml down -v --remove-orphans >/dev/null 2>&1 || true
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
docker compose -f ../compose.yaml up -d --build

echo "--- waiting for ingress + all backends ---"
wait_ready
echo "stack up"

echo
echo "--- initial probe of every backend (rif near 0 before load, rif=0 means no data yet for successful response) ---"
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
# `-w '\n'` separates them. Parallel curls share one stdout pipe, so responses
# can still interleave mid-line; `grep -o` emits *every* hostname match on a
# line (a greedy sed capture would keep only the last and silently drop the
# rest), so merged lines no longer lose counts. Failed/timed-out curls still
# produce no line — that gap is the only legitimate shortfall from
# TALLY_REQUESTS, and we report it below.
yes "$INGRESS" | head -n "$TALLY_REQUESTS" \
  | xargs -P "$TALLY_CONCURRENCY" -n1 curl -fsS --max-time 10 -w '\n' \
  | grep -o '"hostname":"[^"]*"' | sed 's/.*:"//;s/"$//' > "$tally_file" || true

echo "requests served per backend (fewer to the hot 'slow' replica = LB working):"
echo "  (steady-state, this tally phase only; the LB stats below count all phases)"
sort "$tally_file" | uniq -c | sort -rn | sed 's/^/  /'
tally_total=$(wc -l < "$tally_file" | tr -d ' ')
tally_lost=$(( TALLY_REQUESTS - tally_total ))
printf '  %-7s %d / %d counted (%d unaccounted: curl failures/timeouts)\n' \
  'total:' "$tally_total" "$TALLY_REQUESTS" "$tally_lost"
rm -f "$tally_file"

echo
# Envoy flushes counters/histograms on a ~5s interval; wait one cycle.
echo "--- waiting 6s for ingress stats flush ---"
sleep 6
echo "--- ingress LB stats (prequal_lb_*) ---"
# Raw Prometheus dump is noisy (HELP/TYPE lines, long metric names). Pull the
# counters/gauges into shell vars and print a compact table instead.
#
# COUNTER SEMANTICS — why selects_total >> TALLY_REQUESTS:
#   select_* counters are cumulative over the whole process lifetime (never
#   reset) and cover every /work request across THREE phases:
#     1. wait_ready  - readiness pokes at /work (small, ~10-15)
#     2. load phase  - LOAD_RPS x LOAD_DURATION *nominal*; bash overhead
#                      (subshell spawn, date +%s 1s granularity) delivers
#                      ~70-80% of nominal — e.g. 120 rps x 12 s = 1440
#                      nominal but ~1000-1170 actual requests.
#     3. tally       - TALLY_REQUESTS (the only phase reflected in the tally above)
#   sel_total = hcl + rand; every choose_host() takes exactly one branch so
#   hcl + rand = every routed /work, nothing double-counted, nothing missed.
#   PReQuaL's own probe RPCs are a SEPARATE code path and do NOT bump these
#   counters. Compare per-replica RATIOS (%), not absolute counts.
stats_raw=$(curl -fsS "$LB_STATS" 2>/dev/null || true)
# val <metric-suffix> -> scalar value, or empty if absent. The real metric name
# carries the `envoy_dynamicmodulescustom_` prefix and an empty `{}` label set,
# e.g. `envoy_..._prequal_lb_select_hcl{} 559`; strip the braces and anchor on
# `prequal_lb_<suffix>$` so select_hcl doesn't also match select_hcl_cold.
val() {
  awk -v m="prequal_lb_$1" '{ n=$1; sub(/\{.*/, "", n) }
                             n ~ (m "$") { print $2; exit }' <<<"$stats_raw"
}
hcl=$(val select_hcl);            hcl=${hcl:-0}
hcl_cold=$(val select_hcl_cold);  hcl_cold=${hcl_cold:-0}
hcl_hot=$(val select_hcl_hot);    hcl_hot=${hcl_hot:-0}
rand=$(val select_random_fallback); rand=${rand:-0}
pool=$(val pool_size);            pool=${pool:-0}
pool_cold=$(val pool_size_cold);  pool_cold=${pool_cold:-0}
pool_hot=$(val pool_size_hot);    pool_hot=${pool_hot:-0}
rif=$(val rif_threshold);         rif=${rif:-0}
sel_total=$(( hcl + rand ))
echo "  (cumulative over wait_ready + load + tally phases; NOT just the ${TALLY_REQUESTS} tally"
echo "   above. probe RPCs do NOT count here. compare RATIOS, not absolute counts.)"
printf '  %-18s %s   (hcl %s | random_fallback %s)\n' 'selects total' "$sel_total" "$hcl" "$rand"
printf '  %-18s %s / %s\n' 'hcl cold/hot' "$hcl_cold" "$hcl_hot"
printf '  %-18s %s  (cold %s | hot %s)\n' 'pool size' "$pool" "$pool_cold" "$pool_hot"
printf '  %-18s %s\n' 'rif_threshold' "$rif"
echo '  per-replica selected (count | share of selects total):'
# Build an IP->hostname map from docker inspect while the stack is still up.
# Format: "IP hostname" per line, one entry per backend container.
ip_map=$(docker compose -f ../compose.yaml ps -q 2>/dev/null \
  | xargs -r docker inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}} {{.Config.Hostname}}' \
  2>/dev/null || true)
# Rewrite `..._select_selected{replica="IP:PORT"} N` -> `    hostname/IP:PORT  N  (P%)`.
# sed extracts IP:PORT + count; awk resolves the IP against ip_map for display.
grep 'prequal_lb_select_selected{replica=' <<<"$stats_raw" \
  | sed -n 's/.*replica="\([^"]*\)"} \(.*\)/\1 \2/p' | sort \
  | awk -v tot="$sel_total" -v map="$ip_map" '
      BEGIN {
        n = split(map, rows, "\n")
        for (i = 1; i <= n; i++) {
          split(rows[i], f, " ")
          if (f[1] != "") ip2host[f[1]] = f[2]
        }
      }
      {
        ip = $1; sub(/:.*/, "", ip)
        label = (ip in ip2host) ? ip2host[ip] " (" $1 ")" : $1
        pct = tot > 0 ? 100*$2/tot : 0
        printf "    %-30s %6d  (%4.1f%%)\n", label, $2, pct
      }'
