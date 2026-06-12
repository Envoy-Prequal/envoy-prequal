#!/bin/bash
set -e

node /app/dist/app.js &
node_pid=$!

envoy -c "${ENVOY_CONFIG}" --log-level "${ENVOY_LOG_LEVEL:-info}" &
envoy_pid=$!

# Exit when either child exits; tini reaps the survivor.
wait -n "$node_pid" "$envoy_pid"
exit $?
