#!/usr/bin/env bash
# rot-reload-broker.sh — test-only broker reload for rotation-check.sh.
#
# Re-renders the tracked nats-server.conf with the CURRENT credentials from the
# test cfg root and restarts the ephemeral broker, so that a successful
# credential rotation is actually served by the broker (the rotation helper's
# stubbed `systemctl restart` delegates here). NEVER touches production.
#
# Env: SPARK_ROT_CFG, SPARK_ROT_BROKER, SPARK_ROT_PORT, SPARK_ROT_REPO, SPARK_ROT_TMP
set -euo pipefail
cfg="${SPARK_ROT_CFG:?}"
broker="${SPARK_ROT_BROKER:?}"
broker_port="${SPARK_ROT_PORT:?}"
repo="${SPARK_ROT_REPO:?}"
tmp="${SPARK_ROT_TMP:?}"

agent_pw=$(awk -F= '$1=="SPARK_AGENT_PASSWORD"{sub(/^SPARK_AGENT_PASSWORD=/,"");print;exit}' "$cfg/nats.env")
bridge_pw=$(awk -F= '$1=="SPARK_BRIDGE_PASSWORD"{sub(/^SPARK_BRIDGE_PASSWORD=/,"");print;exit}' "$cfg/nats.env")
ps=$(awk -F= '$1=="SPARK_AGENT_PUBLISH_SUBJECT"{sub(/^SPARK_AGENT_PUBLISH_SUBJECT=/,"");print;exit}' "$cfg/nats.env")

bconf="$tmp/broker.rendered"
AWK_AP="$agent_pw" AWK_BP="$bridge_pw" AWK_PS="$ps" awk '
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
' "$repo/deploy/nats/nats-server.conf" >"$bconf"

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
      # A Docker proxy can briefly accept TCP while its container exits.
      # Require three consecutive NATS protocol greetings with the container
      # still running before the caller starts credential verification.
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

# Remove any prior instance and wait for Docker to release the port mapping
# before rebinding. Retry the complete remove/wait/run/readiness sequence on
# transient name, port, or container-start failures.
docker rm --force "$broker" >/dev/null 2>&1 || true
if ! wait_port_closed; then
  echo "rot-reload-broker: port ${broker_port} remained busy after removing $broker" >&2
  exit 1
fi
: >"$tmp/broker-last.log"
for _ in $(seq 1 8); do
  if docker run --detach --name "$broker" \
    --publish "127.0.0.1:${broker_port}:4222" \
    --volume "$bconf:/etc/nats/nats-server.conf:ro" \
    nats:2-alpine --config /etc/nats/nats-server.conf --addr 0.0.0.0 --port 4222 >/dev/null 2>&1; then
    if wait_broker_ready; then
      exit 0
    fi
    docker logs "$broker" >"$tmp/broker-last.log" 2>&1 || true
  fi
  docker rm --force "$broker" >/dev/null 2>&1 || true
  if ! wait_port_closed; then
    echo "rot-reload-broker: port ${broker_port} was not released between launch attempts" >&2
    cat "$tmp/broker-last.log" >&2
    exit 1
  fi
  sleep 0.5
done
echo "rot-reload-broker: failed to start container $broker on port ${broker_port}" >&2
cat "$tmp/broker-last.log" >&2
exit 1
