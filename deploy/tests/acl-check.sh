#!/usr/bin/env bash
# acl-check.sh — verify NATS authorization boundaries against an EPHEMERAL
# broker.
#
# Integration test (SPARK_SIGNALS_INTEGRATION=1). NEVER touches production. It
# starts a uniquely-named NATS container on a loopback port with the tracked
# nats-server.conf, then proves:
#   * the agent identity can publish its allowed subject;
#   * the agent identity CANNOT publish outside its ACL;
#   * the agent identity CANNOT subscribe;
#   * the bridge identity can subscribe to spark.v1.>;
#   * the bridge identity CANNOT publish.
#
# Credentials are generated randomly for this run and never printed.
set -euo pipefail

repo_root=${1:?"usage: acl-check.sh REPO_ROOT"}
container="spark-signals-acl-test-$$"
port=14224
conf=$(mktemp)
agent_env=$(mktemp)
bridge_env=$(mktemp)
wire_client="$repo_root/deploy/tests/nats-wire-client.py"
trap 'docker rm --force "$container" >/dev/null 2>&1 || true; rm -f -- "$conf" "$agent_env" "$bridge_env"' EXIT

# Force digit-leading values: rendered NATS string literals must not be parsed
# as numbers. This is a regression case for credential rotation.
agent_pw="0$(openssl rand -hex 24)"
bridge_pw="1$(openssl rand -hex 24)"
publish_subject="spark.v1.acl.aclnode.>"
chmod 0600 "$agent_env" "$bridge_env"
{
  printf 'NATS_URL=nats://127.0.0.1:%s\n' "$port"
  printf 'NATS_USER=spark-agent\n'
  printf 'NATS_PASSWORD=%s\n' "$agent_pw"
} >"$agent_env"
{
  printf 'NATS_URL=nats://127.0.0.1:%s\n' "$port"
  printf 'NATS_USER=spark-bridge\n'
  printf 'NATS_PASSWORD=%s\n' "$bridge_pw"
} >"$bridge_env"

# Render a concrete server config with literal string substitution (the same
# approach nats-run.sh uses). awk gsub treats the search as a regex, so we use
# index()+substr for safe literal replacement of any secret value.
render_config() {
  AWK_AP="$agent_pw" AWK_BP="$bridge_pw" AWK_PS="$publish_subject" awk '
    function lit(line, search, replace,    out, i, n) {
      n = length(search); out = ""
      while ((i = index(line, search)) > 0) {
        out = out substr(line, 1, i-1) replace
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
  ' "$repo_root/deploy/nats/nats-server.conf"
}
render_config >"$conf"

docker run --detach --rm --name "$container" \
  --publish "127.0.0.1:${port}:4222" \
  --volume "$conf:/etc/nats/nats-server.conf:ro" \
  nats:2-alpine --config /etc/nats/nats-server.conf --addr 0.0.0.0 --port 4222 >/dev/null
sleep 1

fail=0
ok()   { printf '  acl PASS: %s\n' "$1"; }
bad()  { printf '  acl FAIL: %s\n' "$1" >&2; fail=$((fail+1)); }

# Helpers read credentials from protected files; no password enters process
# arguments or an inspect-visible container environment.
try_pub() { # try_pub ENV_FILE SUBJECT
  local env_file=$1 subject=$2
  python3 "$wire_client" --env-file "$env_file" pub --subject "$subject" >/dev/null 2>&1
}
try_sub_probe() { # try_sub_probe ENV_FILE SUBJECT -> 0 if subscribe permitted
  local env_file=$1 subject=$2
  python3 "$wire_client" --env-file "$env_file" sub --subject "$subject" >/dev/null 2>&1
}

# Agent publishes its allowed subject -> should succeed.
if try_pub "$agent_env" "spark.v1.acl.aclnode.inventory"; then ok "agent publishes allowed subject"; else bad "agent could not publish allowed subject"; fi
# Agent publishes outside ACL -> should fail.
if try_pub "$agent_env" "spark.v1.foreign.node.inventory"; then bad "agent published outside its ACL"; else ok "agent denied publish outside ACL"; fi
# Agent subscribes -> should be denied (publish-only).
if try_sub_probe "$agent_env" "spark.v1.>"; then bad "agent was allowed to subscribe"; else ok "agent denied subscribe (publish-only)"; fi
# Bridge subscribes -> should be permitted.
if try_sub_probe "$bridge_env" "spark.v1.>"; then ok "bridge subscribes spark.v1.>"; else bad "bridge could not subscribe"; fi
# Bridge publishes -> should be denied.
if try_pub "$bridge_env" "spark.v1.anything"; then bad "bridge was allowed to publish"; else ok "bridge denied publish (subscribe-only)"; fi

[ "$fail" -eq 0 ] || exit 1
