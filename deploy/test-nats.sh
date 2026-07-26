#!/usr/bin/env bash
set -euo pipefail

repo_root=${1:-"$HOME/projects/spark-signals"}
agent="$repo_root/target/release/spark-agent"
server_container="spark-signals-nats-test-$$"
sample_file=$(mktemp)
agent_password=$(openssl rand -hex 24)
bridge_password=$(openssl rand -hex 24)
server_conf=$(mktemp)
bridge_env=$(mktemp)
wire_client="$repo_root/deploy/tests/nats-wire-client.py"
set -a
. "$repo_root/.env.test"
set +a
publish_subject="spark.v1.${SPARK_TEST_SITE}.${SPARK_TEST_NODE}.>"
sample_subject="spark.v1.${SPARK_TEST_SITE}.${SPARK_TEST_NODE}.sample.system"

cleanup() {
  docker rm --force "$server_container" >/dev/null 2>&1 || true
  rm -f "$sample_file" "$server_conf" "$bridge_env"
}
trap cleanup EXIT

chmod 0600 "$server_conf" "$bridge_env"
AWK_AP="$agent_password" AWK_BP="$bridge_password" AWK_PS="$publish_subject" awk '
  function lit(line, search, replace,    out, i, n) {
    n = length(search); out = ""
    while ((i = index(line, search)) > 0) {
      out = out substr(line, 1, i - 1) replace
      line = substr(line, i + n)
    }
    return out line
  }
  {
    $0 = lit($0, "$SPARK_AGENT_PASSWORD", "\"" ENVIRON["AWK_AP"] "\"")
    $0 = lit($0, "$SPARK_BRIDGE_PASSWORD", "\"" ENVIRON["AWK_BP"] "\"")
    $0 = lit($0, "$SPARK_AGENT_PUBLISH_SUBJECT", "\"" ENVIRON["AWK_PS"] "\"")
    print
  }
' "$repo_root/deploy/nats/nats-server.conf" >"$server_conf"
{
  printf 'NATS_URL=nats://127.0.0.1:14222\n'
  printf 'NATS_USER=spark-bridge\n'
  printf 'NATS_PASSWORD=%s\n' "$bridge_password"
} >"$bridge_env"

docker run --detach --rm --name "$server_container" \
  --publish 127.0.0.1:14222:4222 \
  --volume "$server_conf:/etc/nats/nats-server.conf:ro" \
  nats:2-alpine --config /etc/nats/nats-server.conf \
  --addr 0.0.0.0 --port 4222 >/dev/null
sleep 1

python3 "$wire_client" --env-file "$bridge_env" subscribe-reconnect \
  --subject "$sample_subject" --count 1 --output "$sample_file" --timeout 20 &
subscriber_pid=$!
sleep 1

NATS_URL=nats://127.0.0.1:14222 NATS_USER=spark-agent \
NATS_PASSWORD="$agent_password" timeout 6 "$agent" \
  --site "$SPARK_TEST_SITE" --node "$SPARK_TEST_NODE" || test $? -eq 124
wait "$subscriber_pid"

jq -e --arg node "$SPARK_TEST_NODE" '.schema == "spark.signal/v1" and .node.id == $node and
  .kind == "metric_batch" and (.points | length > 0)' \
  "$sample_file" >/dev/null
printf 'Authenticated NATS publication received and schema-validated\n'
