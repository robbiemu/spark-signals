#!/usr/bin/env bash
# rotation-check.sh — verify credential rotation SUCCESS and rollback paths
# against an ephemeral broker, WITHOUT touching production.
#
# Integration test (SPARK_SIGNALS_INTEGRATION=1, root). It stands up a real
# ephemeral NATS broker (distinct name/port, never production), points the
# rotation helper at it via SPARK_SIGNALS_* env overrides, and exercises:
#   * successful 'agent' rotation: new accepted, old rejected, publish ACL OK;
#   * successful 'bridge' rotation: new accepted, old rejected;
#   * successful 'all' rotation;
#   * rollback when post-rotation validation fails (unreachable probe port);
#   * refusal of bad scope, root guard, tracing guard;
#   * no credential values in helper output; temp backup cleanup.
#
# A stubbed `systemctl` records calls and never touches the real system
# manager, so no production service is restarted.
set -euo pipefail

repo_root=${1:?"usage: rotation-check.sh REPO_ROOT"}
helper="$repo_root/deploy/lib/rotate-nats-credentials.sh"
tmp=$(mktemp -d /tmp/spark-rot.XXXXXX)
stubbin="$tmp/bin"
mkdir -p "$stubbin"
cfg="$tmp/cfg"
state="$tmp/state"
mkdir -p "$cfg" "$state"

# Ephemeral broker.
broker="spark-signals-rot-broker-$$"
broker_port=${SPARK_ROT_TEST_PORT:-}
if [ -z "$broker_port" ]; then
  # Avoid colliding with another test run or a locally occupied fixed port.
  # Docker still performs the authoritative bind; launch retries handle the
  # small bind-to-port-selection race.
  broker_port=$(python3 - <<'PY'
import socket
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])
PY
  )
fi
broker_conf=$(mktemp "$tmp/broker.XXXXXX")

cleanup() {
  docker rm --force "$broker" >/dev/null 2>&1 || true
  rm -rf -- "$tmp"
}
trap cleanup EXIT

# Stub systemctl: record calls. For a NATS restart, delegate to the standalone
# broker-reload helper so a successful rotation is actually served by the
# ephemeral broker (otherwise the stubbed restart would leave old creds and the
# new-cred probe would falsely fail). Other units: no-op success. The real
# system manager is never touched.
cat >"$stubbin/systemctl" <<'STUB'
#!/usr/bin/env bash
echo "systemctl $*" >> "${STUBCTL_LOG:-/dev/null}"
# Find the unit name anywhere in the args (flags like --quiet shift positions).
unit=""
for a in "$@"; do
  case "$a" in
    spark-signals-nats.service|spark-agent.service|spark-otel-bridge.service) unit="$a" ;;
  esac
done
case "$1" in
  restart)
    if [ "$unit" = "spark-signals-nats.service" ]; then
      # Preserve the real reload result. Masking it here makes the production
      # helper wait on a broker that the test fixture failed to start and loses
      # the useful launch diagnostic.
      exec "${SPARK_ROT_REPO}/deploy/tests/rot-reload-broker.sh"
    fi
    exit 0
    ;;
  is-active)
    case "$unit" in
      spark-agent.service|spark-otel-bridge.service|spark-signals-nats.service) exit 0 ;;
      *) exit 3 ;;
    esac
    ;;
  *) exit 0 ;;
esac
STUB
chmod +x "$stubbin/systemctl"

# Fault-injection wrapper used to prove that a failure between the broker and
# client rewrites restores the complete snapshot. Normal calls delegate to the
# system mv.
cat >"$stubbin/mv" <<'STUB'
#!/usr/bin/env bash
target=${!#}
if [ -n "${SPARK_ROT_FAIL_MV_TARGET:-}" ] &&
   [[ "$target" == */"$SPARK_ROT_FAIL_MV_TARGET" ]]; then
  exit 73
fi
exec /usr/bin/mv "$@"
STUB
chmod +x "$stubbin/mv"

fail=0
ok()  { printf '  rotation PASS: %s\n' "$1"; }
bad() { printf '  rotation FAIL: %s\n' "$1" >&2; fail=$((fail+1)); }

# Render a concrete broker config from the tracked template + a set of creds.
render_broker_conf() {
  local agent_pw=$1 bridge_pw=$2 publish_subject=$3 out=$4
  AWK_AP="$agent_pw" AWK_BP="$bridge_pw" AWK_PS="$publish_subject" awk '
    function lit(line, s, r,    out, i, n) {
      n = length(s); out = ""
      while ((i = index(line, s)) > 0) { out = out substr(line,1,i-1) r; line = substr(line, i+n) }
      return out line
    }
    {
      $0 = lit($0, "$SPARK_AGENT_PASSWORD", "\"" ENVIRON["AWK_AP"] "\"")
      $0 = lit($0, "$SPARK_BRIDGE_PASSWORD", "\"" ENVIRON["AWK_BP"] "\"")
      $0 = lit($0, "$SPARK_AGENT_PUBLISH_SUBJECT", "\"" ENVIRON["AWK_PS"] "\"")
      gsub(/^listen: 127.0.0.1:4222$/, "listen: 0.0.0.0:4222")
      print
    }
  ' "$repo_root/deploy/nats/nats-server.conf" >"$out"
}

port_is_open() {
  python3 - "$broker_port" <<'PY' >/dev/null 2>&1
import socket, sys
try:
    with socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=0.25):
        raise SystemExit(0)
except OSError:
    raise SystemExit(1)
PY
}

wait_port_closed() {
  local tries=40
  while [ "$tries" -gt 0 ]; do
    if ! port_is_open; then
      return 0
    fi
    tries=$((tries - 1))
    sleep 0.25
  done
  return 1
}

broker_is_ready() {
  python3 - "$broker_port" <<'PY' >/dev/null 2>&1
import socket, sys
try:
    with socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=0.5) as sock:
        sock.settimeout(0.5)
        greeting = sock.recv(4096)
        raise SystemExit(0 if greeting.startswith(b"INFO ") else 1)
except OSError:
    raise SystemExit(1)
PY
}

wait_broker_ready() {
  local tries=80 stable=0
  while [ "$tries" -gt 0 ]; do
    if [ "$(docker inspect -f '{{.State.Running}}' "$broker" 2>/dev/null || echo false)" != true ]; then
      return 1
    fi
    if broker_is_ready; then
      stable=$((stable + 1))
      # Docker's port proxy can briefly accept a TCP connection while its
      # container is exiting. Require three consecutive NATS INFO greetings
      # with the container still running before handing control back.
      if [ "$stable" -ge 3 ]; then
        return 0
      fi
    else
      stable=0
    fi
    tries=$((tries - 1))
    sleep 0.25
  done
  return 1
}

start_broker() {
  docker rm --force "$broker" >/dev/null 2>&1 || true
  if ! wait_port_closed; then
    echo "rotation-check: port ${broker_port} remained busy after removing $broker" >&2
    return 1
  fi
  render_broker_conf "$1" "$2" "$3" "$broker_conf"
  : >"$tmp/broker-last.log"
  for _ in $(seq 1 8); do
    if docker run --detach --name "$broker" \
      --publish "127.0.0.1:${broker_port}:4222" \
      --volume "$broker_conf:/etc/nats/nats-server.conf:ro" \
      nats:2-alpine --config /etc/nats/nats-server.conf --addr 0.0.0.0 --port 4222 >"$tmp/docker-run.out" 2>&1; then
      if wait_broker_ready; then
        return 0
      fi
      docker logs "$broker" >"$tmp/broker-last.log" 2>&1 || true
    else
      cp "$tmp/docker-run.out" "$tmp/broker-last.log"
    fi
    docker rm --force "$broker" >/dev/null 2>&1 || true
    if ! wait_port_closed; then
      echo "rotation-check: port ${broker_port} was not released between launch attempts" >&2
      cat "$tmp/broker-last.log" >&2
      return 1
    fi
    sleep 0.5
  done
  echo "rotation-check: failed to start $broker on port ${broker_port}" >&2
  cat "$tmp/broker-last.log" >&2
  return 1
}

# Seed operator state under the isolated cfg root with a given cred pair.
seed_state() {
  local agent_pw=$1 bridge_pw=$2
  local publish_subject="spark.v1.rot.rot_node.>"
  umask 077
  {
    printf 'SPARK_AGENT_PASSWORD=%s\n' "$agent_pw"
    printf 'SPARK_BRIDGE_PASSWORD=%s\n' "$bridge_pw"
    printf 'SPARK_AGENT_PUBLISH_SUBJECT=%s\n' "$publish_subject"
  } >"$cfg/nats.env"; chmod 600 "$cfg/nats.env"; chown root:root "$cfg/nats.env"
  {
    printf 'NATS_URL=nats://127.0.0.1:%s\n' "$broker_port"
    printf 'NATS_USER=spark-agent\n'
    printf 'NATS_PASSWORD=%s\n' "$agent_pw"
  } >"$cfg/agent.env"; chmod 640 "$cfg/agent.env"; chown root:root "$cfg/agent.env"
  {
    printf 'NATS_URL=nats://127.0.0.1:%s\n' "$broker_port"
    printf 'NATS_USER=spark-bridge\n'
    printf 'NATS_PASSWORD=%s\n' "$bridge_pw"
  } >"$cfg/bridge.env"; chmod 640 "$cfg/bridge.env"; chown root:root "$cfg/bridge.env"
  echo "$publish_subject"
}

# Run the helper against the isolated cfg root, pointed at the live broker.
run_rotation() {
  local scope=$1
  STUBCTL_LOG="$tmp/systemctl.log" \
  SPARK_SIGNALS_CONFIG_ROOT="$cfg" \
  SPARK_SIGNALS_NATS_HOST="127.0.0.1" \
  SPARK_SIGNALS_NATS_PORT="$broker_port" \
  SPARK_SIGNALS_NATS_CONTAINER="$broker" \
  SPARK_ROT_CFG="$cfg" \
  SPARK_ROT_BROKER="$broker" \
  SPARK_ROT_PORT="$broker_port" \
  SPARK_ROT_REPO="$repo_root" \
  SPARK_ROT_TMP="$tmp" \
  SPARK_ROT_FAIL_MV_TARGET="${SPARK_ROT_FAIL_MV_TARGET:-}" \
  PATH="$stubbin:$PATH" \
    bash "$helper" "$scope" >"$tmp/out.log" 2>&1
}

# ---------- SUCCESS: agent rotation ----------
agent_pw=$(openssl rand -hex 32)
bridge_pw=$(openssl rand -hex 32)
start_broker "$agent_pw" "$bridge_pw" "spark.v1.rot.rot_node.>"
seed_state "$agent_pw" "$bridge_pw" >/dev/null
if run_rotation agent; then
  ok "successful 'agent' rotation"
else
  bad "successful 'agent' rotation"; cat "$tmp/out.log" >&2
fi
if grep -q 'new credentials accepted' "$tmp/out.log"; then
  ok "agent: new accepted/old rejected verified"
else
  bad "agent: verification message missing"
fi
if grep -Eq "$agent_pw|$bridge_pw" "$tmp/out.log"; then
  bad "agent: credential leaked in output"
else
  ok "agent: no credential values in output"
fi

# ---------- SUCCESS: bridge rotation ----------
agent_pw=$(openssl rand -hex 32)
bridge_pw=$(openssl rand -hex 32)
start_broker "$agent_pw" "$bridge_pw" "spark.v1.rot.rot_node.>"
seed_state "$agent_pw" "$bridge_pw" >/dev/null
if run_rotation bridge; then
  ok "successful 'bridge' rotation"
else
  bad "successful 'bridge' rotation"; cat "$tmp/out.log" >&2
fi
if grep -Eq "$agent_pw|$bridge_pw" "$tmp/out.log"; then
  bad "bridge: credential leaked in output"
else
  ok "bridge: no credential values in output"
fi

# ---------- SUCCESS: all rotation ----------
agent_pw=$(openssl rand -hex 32)
bridge_pw=$(openssl rand -hex 32)
start_broker "$agent_pw" "$bridge_pw" "spark.v1.rot.rot_node.>"
seed_state "$agent_pw" "$bridge_pw" >/dev/null
if run_rotation all; then
  ok "successful 'all' rotation"
else
  bad "successful 'all' rotation"; cat "$tmp/out.log" >&2
fi

# ---------- ROLLBACK: unreachable probe port (forced failure) ----------
agent_pw=$(openssl rand -hex 32)
bridge_pw=$(openssl rand -hex 32)
start_broker "$agent_pw" "$bridge_pw" "spark.v1.rot.rot_node.>"
seed_state "$agent_pw" "$bridge_pw" >/dev/null
h_nats_before=$(sha256sum "$cfg/nats.env" | awk '{print $1}')
h_agent_before=$(sha256sum "$cfg/agent.env" | awk '{print $1}')
h_bridge_before=$(sha256sum "$cfg/bridge.env" | awk '{print $1}')
run_before=$(find /run -maxdepth 1 -name "spark-signals-rotate*" 2>/dev/null | wc -l)
# Point the helper at an UNREACHABLE port so verification fails and rollback fires.
STUBCTL_LOG="$tmp/systemctl.log" \
SPARK_SIGNALS_CONFIG_ROOT="$cfg" \
SPARK_SIGNALS_NATS_HOST="127.0.0.1" \
SPARK_SIGNALS_NATS_PORT="59999" \
SPARK_SIGNALS_NATS_CONTAINER="$broker" \
SPARK_ROT_CFG="$cfg" \
SPARK_ROT_BROKER="$broker" \
SPARK_ROT_PORT="$broker_port" \
SPARK_ROT_REPO="$repo_root" \
SPARK_ROT_TMP="$tmp" \
PATH="$stubbin:$PATH" \
  bash "$helper" all >"$tmp/out.log" 2>&1 && rc=0 || rc=$?
if [ "$rc" -ne 0 ]; then ok "forced failure exits non-zero (rollback path)"; else bad "forced failure unexpectedly succeeded"; fi
h_nats_after=$(sha256sum "$cfg/nats.env" | awk '{print $1}')
h_agent_after=$(sha256sum "$cfg/agent.env" | awk '{print $1}')
h_bridge_after=$(sha256sum "$cfg/bridge.env" | awk '{print $1}')
if [ "$h_nats_before" = "$h_nats_after" ]; then ok "rollback: nats.env restored"; else bad "rollback: nats.env changed"; fi
if [ "$h_agent_before" = "$h_agent_after" ]; then ok "rollback: agent.env restored"; else bad "rollback: agent.env changed"; fi
if [ "$h_bridge_before" = "$h_bridge_after" ]; then ok "rollback: bridge.env restored"; else bad "rollback: bridge.env changed"; fi
run_after=$(find /run -maxdepth 1 -name "spark-signals-rotate*" 2>/dev/null | wc -l)
if [ "$run_after" -le "$run_before" ]; then ok "rollback: temp backup cleaned up"; else bad "rollback: temp backup left in /run"; fi
if [ "$(stat -c '%a' "$cfg/nats.env")" = "600" ]; then
  ok "rollback: nats.env mode preserved"
else
  bad "rollback: nats.env mode changed"
fi
if [ "$(stat -c '%a' "$cfg/agent.env")" = "640" ]; then
  ok "rollback: agent.env mode preserved"
else
  bad "rollback: agent.env mode changed"
fi
if [ "$(stat -c '%a' "$cfg/bridge.env")" = "640" ]; then
  ok "rollback: bridge.env mode preserved"
else
  bad "rollback: bridge.env mode changed"
fi

# ---------- TRANSACTION: failure between broker/client rewrites ----------
check_mid_rewrite_rollback() {
  local scope=$1 fail_target=$2
  local before_nats before_client after_nats after_client client_file
  agent_pw=$(openssl rand -hex 32)
  bridge_pw=$(openssl rand -hex 32)
  start_broker "$agent_pw" "$bridge_pw" "spark.v1.rot.rot_node.>"
  seed_state "$agent_pw" "$bridge_pw" >/dev/null
  case "$scope" in
    agent) client_file="$cfg/agent.env" ;;
    bridge) client_file="$cfg/bridge.env" ;;
    *) return 2 ;;
  esac
  before_nats=$(sha256sum "$cfg/nats.env" | awk '{print $1}')
  before_client=$(sha256sum "$client_file" | awk '{print $1}')
  if SPARK_ROT_FAIL_MV_TARGET="$fail_target" run_rotation "$scope"; then
    bad "$scope: injected client rewrite failure unexpectedly succeeded"
    return
  fi
  after_nats=$(sha256sum "$cfg/nats.env" | awk '{print $1}')
  after_client=$(sha256sum "$client_file" | awk '{print $1}')
  if [ "$before_nats" = "$after_nats" ] && [ "$before_client" = "$after_client" ]; then
    ok "$scope: mid-rewrite failure restored broker and client files"
  else
    bad "$scope: mid-rewrite failure left mixed credentials"
  fi
  if find "$cfg" -maxdepth 1 -name '.rotate.*' -print -quit | grep -q .; then
    bad "$scope: failed rewrite left a temporary secret file"
  else
    ok "$scope: failed rewrite cleaned temporary secret files"
  fi
}

check_mid_rewrite_rollback agent agent.env
check_mid_rewrite_rollback bridge bridge.env

# ---------- refusal checks ----------
if STUBCTL_LOG=/dev/null SPARK_SIGNALS_CONFIG_ROOT="$cfg" PATH="$stubbin:$PATH" bash "$helper" bogus >/dev/null 2>&1; then
  bad "refuses bad scope"
else
  ok "refuses bad scope"
fi
if grep -q 'must run as root' "$helper"; then
  ok "has root guard"
else
  bad "missing root guard"
fi
if grep -q 'shell tracing' "$helper"; then
  ok "has tracing guard"
else
  bad "missing tracing guard"
fi

[ "$fail" -eq 0 ] || exit 1
