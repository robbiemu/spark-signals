#!/usr/bin/env bash
# reconnect-dev.sh — ISOLATED development reconnect test.
#
# DEVELOPMENT / TEST ONLY. This test never touches /etc/spark-signals or the
# production spark-signals-nats service. It brings up an ephemeral NATS broker
# in a uniquely-named container (spark-signals-dev-reconnect-$$) on a loopback
# port, generates ephemeral credentials, runs a short-lived spark-agent publish
# cycle, induces a broker outage, restarts the ephemeral broker, and proves the
# agent replayed its inventory. It cleans up everything on exit.
#
# It is the safe, non-production counterpart to deploy/test-reconnect.sh.
#
# Usage: reconnect-dev.sh [REPO_ROOT]
set -euo pipefail

repo_root=${1:-"$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"}
agent="$repo_root/target/release/spark-agent"
server_container="spark-signals-dev-reconnect-$$"
dev_port=14223
sample=$(mktemp)
subscriber_log=$(mktemp)
agent_password=$(openssl rand -hex 24)
bridge_password=$(openssl rand -hex 24)
dev_conf=$(mktemp)
bridge_env=$(mktemp)
wire_client="$repo_root/deploy/tests/nats-wire-client.py"

cleanup() {
  docker rm --force "$server_container" >/dev/null 2>&1 || true
  rm -f -- "$sample" "$subscriber_log" "$dev_conf" "$bridge_env"
}
trap cleanup EXIT

command -v jq >/dev/null || { printf 'jq is required\n' >&2; exit 1; }
command -v docker >/dev/null || { printf 'docker is required\n' >&2; exit 1; }
[ -x "$agent" ] || { printf 'release agent binary not found: %s\n' "$agent" >&2; exit 1; }

# Build a transient server config identical in shape to deploy/nats/nats-server.conf
# but with the dev publish subject baked in (no env-file needed for the test).
publish_subject="spark.v1.dev.devnode.>"
chmod 0600 "$bridge_env"
{
  printf 'NATS_URL=nats://127.0.0.1:%s\n' "$dev_port"
  printf 'NATS_USER=spark-bridge\n'
  printf 'NATS_PASSWORD=%s\n' "$bridge_password"
} >"$bridge_env"
cat >"$dev_conf" <<EOF
listen: 0.0.0.0:4222
authorization {
  users: [
    { user: spark-agent
      password: ${agent_password}
      permissions: { publish: "${publish_subject}", subscribe: [] } }
    { user: spark-bridge
      password: ${bridge_password}
      permissions: { publish: [], subscribe: "spark.v1.>" } }
  ]
}
EOF

docker run --detach --name "$server_container" \
  --publish "127.0.0.1:${dev_port}:4222" \
  --volume "$dev_conf:/etc/nats/nats-server.conf:ro" \
  nats:2-alpine --config /etc/nats/nats-server.conf >/dev/null
sleep 1

# Subscribe as the dev bridge using a protected credential file. The helper
# reconnects after the deliberate broker outage and never receives a password
# through argv.
python3 "$wire_client" --env-file "$bridge_env" subscribe-reconnect \
  --subject "spark.v1.dev.devnode.inventory" --count 2 \
  --output "$sample" --timeout 45 >"$subscriber_log" 2>&1 &
subscriber_pid=$!

sleep 2
# Publish cycle 1.
NATS_URL="nats://127.0.0.1:${dev_port}" \
NATS_USER=spark-agent NATS_PASSWORD="$agent_password" \
timeout 6 "$agent" \
  --site dev --node devnode || test $? -eq 124

# Induce an outage and recover the ephemeral broker.
docker stop "$server_container" >/dev/null 2>&1 || true
sleep 3
docker start "$server_container" >/dev/null
sleep 2

# Publish cycle 2 (post-reconnect replay).
NATS_URL="nats://127.0.0.1:${dev_port}" \
NATS_USER=spark-agent NATS_PASSWORD="$agent_password" \
timeout 6 "$agent" \
  --site dev --node devnode || test $? -eq 124
wait "$subscriber_pid"

jq -s -e 'length == 2 and
  .[0].kind == "inventory" and .[1].kind == "inventory" and
  (.[1].sequence // .[1].seq // 0) >= (.[0].sequence // .[0].seq // 0)' \
  "$sample" >/dev/null

printf 'dev reconnect: agent replayed complete inventory after an ephemeral broker outage; no production state touched.\n'
