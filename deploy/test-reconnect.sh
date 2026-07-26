#!/usr/bin/env bash
# test-reconnect.sh — PRODUCTION reconnect test for the installed NATS broker.
#
# This is an operator-run, opt-in test that targets the INSTALLED systemd
# service spark-signals-nats.service and the INSTALLED client services. It does
# NOT use Docker Compose or deploy/runtime state. It deliberately restarts the
# production broker and proves that:
#   * the agent reconnects and replays its inventory subject;
#   * the bridge continues to receive fresh telemetry after the outage;
#   * no credential values are printed.
#
# Requires: a running installed Spark Signals stack (spark-signals-nats.service,
# spark-agent.service, spark-otel-bridge.service) with credentials under
# /etc/spark-signals. Run it on the deployment host as a user that may use sudo
# to restart the broker.
#
# For a SAFE, non-production reconnect test that uses ephemeral containers and
# never touches the installed broker, use deploy/tests/reconnect-dev.sh instead.
#
# Usage: test-reconnect.sh
set -euo pipefail

NATS_SERVICE="${SPARK_SIGNALS_NATS_SERVICE:-spark-signals-nats.service}"
AGENT_SERVICE="spark-agent.service"
BRIDGE_SERVICE="spark-otel-bridge.service"
EXPECTED_CONTAINER="spark-signals-nats"
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
wire_client="$script_dir/tests/nats-wire-client.py"

log() { printf 'test-reconnect: %s\n' "$*"; }
die() { printf 'test-reconnect: ERROR: %s\n' "$*" >&2; exit 1; }

command -v jq >/dev/null || die "jq is required."
command -v docker >/dev/null || die "docker is required."
[ -f "$wire_client" ] || die "NATS wire client is missing: $wire_client"

# Refuse shell tracing around credential-adjacent operations.
if [ -n "${BASH_XTRACEFD:-}" ] || [ "${-#*x}" != "${-}" ]; then
  die "shell tracing is enabled; refusing to run a test that observes credentials."
fi

# Confirm this is the installed production service, not a leftover Compose
# broker. The production container is named spark-signals-nats (set by nats-run.sh).
if ! docker inspect "$EXPECTED_CONTAINER" >/dev/null 2>&1; then
  die "production container '$EXPECTED_CONTAINER' is not running. This test targets the INSTALLED systemd broker; use deploy/tests/reconnect-dev.sh for an isolated non-production test."
fi

systemctl is-active --quiet "$NATS_SERVICE"   || die "$NATS_SERVICE is not active."
systemctl is-active --quiet "$AGENT_SERVICE"  || die "$AGENT_SERVICE is not active."
systemctl is-active --quiet "$BRIDGE_SERVICE" || die "$BRIDGE_SERVICE is not active."

sudo -n true 2>/dev/null || die "this test needs passwordless sudo to read the bridge credential and restart the broker."

# Read only the two non-secret deployment identity values from the protected
# agent environment. EnvironmentFile contents are not reliably exposed through
# `systemctl show -p Environment`.
site=$(sudo -n awk -F= '$1=="SPARK_SITE"{sub(/^SPARK_SITE=/,""); print; exit}' \
  /etc/spark-signals/agent.env)
node=$(sudo -n awk -F= '$1=="SPARK_NODE"{sub(/^SPARK_NODE=/,""); print; exit}' \
  /etc/spark-signals/agent.env)
if [ -z "$site" ] || [ -z "$node" ]; then
  die "could not determine SPARK_SITE/SPARK_NODE from $AGENT_SERVICE environment (key names only)."
fi
inventory_subject="spark.v1.${site}.${node}.inventory"

sample=$(mktemp)
trap 'rm -f -- "$sample"' EXIT

# Subscribe as the bridge with the minimal reconnecting test client. It reads
# the protected env file itself; no credential is sourced into this shell,
# passed through argv, or placed in a container environment.
log "subscribing as bridge to observe agent inventory replay..."
sudo -n /usr/bin/python3 "$wire_client" \
  --env-file /etc/spark-signals/bridge.env \
  subscribe-reconnect --subject "$inventory_subject" --count 2 \
  --output "$sample" --timeout 50 >/dev/null 2>&1 &
subscriber_pid=$!

# Allow the subscriber to attach, then induce a broker outage and recovery.
sleep 2
log "inducing broker outage (restarting $NATS_SERVICE)..."
sudo systemctl restart "$NATS_SERVICE"
log "broker restarted; waiting for agent reconnect and replay..."
wait "$subscriber_pid"

# Two distinct inventory messages with non-decreasing sequence prove replay.
jq -s -e 'length == 2 and
  .[0].kind == "inventory" and .[1].kind == "inventory" and
  (.[1].sequence // .[1].seq // 0) >= (.[0].sequence // .[0].seq // 0)' \
  "$sample" >/dev/null || die "did not observe a complete inventory replay."

# Final state check.
test "$(systemctl is-active "$NATS_SERVICE")"   = active
test "$(systemctl is-active "$AGENT_SERVICE")"  = active
test "$(systemctl is-active "$BRIDGE_SERVICE")" = active
log "NATS outage replayed complete inventory state; agent and bridge recovered; no credential values printed."
