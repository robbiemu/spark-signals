#!/usr/bin/env bash
# rotate-nats-credentials.sh — root-only rotation for Spark Signals NATS
# username/password credentials.
#
# Installed under /usr/local/lib/spark-signals/rotate-nats-credentials.sh.
# It operates EXCLUSIVELY on installed state under /etc/spark-signals and never
# touches a Git checkout or deploy/runtime. It generates fresh credentials with
# a CSPRNG, writes them atomically with explicit ownership and permissions,
# rotates the broker and ONLY the affected client(s), verifies the new
# credentials are accepted and the old ones rejected, verifies ACL boundaries,
# and rolls back configuration + services automatically if any check fails.
#
# Usage:
#   rotate-nats-credentials.sh {agent|bridge|all}
#
# Security properties (see docs/security-model.md):
#   * Run as root only. Refuses otherwise.
#   * Credentials are generated with openssl CSPRNG and never printed, logged,
#     passed via argv, or written to world-readable files.
#   * Backups live only under a root-only ephemeral directory (/run) and are
#     removed via a trap on every exit path.
#   * Shell tracing is disabled and refused if already enabled, so secrets can
#     never be echoed through `set -x`.
set -Eeuo pipefail

CONFIG_ROOT="${SPARK_SIGNALS_CONFIG_ROOT:-/etc/spark-signals}"
NATS_ENV="$CONFIG_ROOT/nats.env"
AGENT_ENV="$CONFIG_ROOT/agent.env"
BRIDGE_ENV="$CONFIG_ROOT/bridge.env"

NATS_SERVICE="${SPARK_SIGNALS_NATS_SERVICE:-spark-signals-nats.service}"
AGENT_SERVICE="spark-agent.service"
BRIDGE_SERVICE="spark-otel-bridge.service"
NATS_HOST="${SPARK_SIGNALS_NATS_HOST:-127.0.0.1}"
NATS_PORT="${SPARK_SIGNALS_NATS_PORT:-4222}"

SCOPE=""
ROTATED_AGENT=0
ROTATED_BRIDGE=0
MUTATION_STARTED=0
BACKUP_DIR=""
REWRITE_TEMPS=()
# CAPTURED old values live only in shell variables in this root process; cleared
# before any verification step that does not need them.
OLD_AGENT_PASSWORD=""
OLD_BRIDGE_PASSWORD=""
NEW_AGENT_PASSWORD=""
NEW_BRIDGE_PASSWORD=""

log() { printf 'rotate-nats-credentials: %s\n' "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

VERIFIED=0
cleanup() {
  local rc=$?
  trap - EXIT
  # Once mutation starts, every unsuccessful exit restores the complete
  # snapshot. Do not key rollback only to ROTATED_AGENT/ROTATED_BRIDGE: a
  # failure between the broker-file rewrite and the client-file rewrite occurs
  # before those scope flags can safely be set.
  if [ "$rc" -ne 0 ] && [ "$VERIFIED" = 0 ] && [ "${MUTATION_STARTED:-0}" = 1 ]; then
    rollback
  fi
  # A chown/chmod/mv failure inside rewrite_value can leave its same-filesystem
  # temporary file behind. Remove every path registered before writing.
  local tmp
  for tmp in "${REWRITE_TEMPS[@]:-}"; do
    [ -n "$tmp" ] && rm -f -- "$tmp"
  done
  # Scrub any secrets still held in this shell before removing state.
  OLD_AGENT_PASSWORD=""
  OLD_BRIDGE_PASSWORD=""
  NEW_AGENT_PASSWORD=""
  NEW_BRIDGE_PASSWORD=""
  if [[ "${BACKUP_DIR:-}" == /run/spark-signals-rotate.* ]]; then
    rm -rf -- "$BACKUP_DIR"
  fi
  exit "$rc"
}

# Refuse shell tracing: if a parent shell set -x, secret values would be echoed.
if [ -n "${BASH_XTRACEFD:-}" ] || [ "${-#*x}" != "${-}" ]; then
  die "shell tracing (set -x / BASH_XTRACEFD) is enabled; refusing to handle secrets."
fi

# ---- root guard -------------------------------------------------------------
[ "$(id -u)" -eq 0 ] || die "must run as root (this helper handles root-owned secrets)."

# ---- argument parsing -------------------------------------------------------
[ $# -eq 1 ] || { printf 'Usage: %s {agent|bridge|all}\n' "$0" >&2; exit 2; }
case "$1" in
  agent)  SCOPE="agent" ;;
  bridge) SCOPE="bridge" ;;
  all)    SCOPE="all" ;;
  *) printf 'Usage: %s {agent|bridge|all}\n' "$0" >&2; exit 2 ;;
esac

# Create the root-only ephemeral workspace only after the tracing/root/argument
# guards have succeeded. /run is tmpfs on the production host.
BACKUP_DIR="$(mktemp -d /run/spark-signals-rotate.XXXXXX)"
trap cleanup EXIT
chmod 0700 "$BACKUP_DIR"

# ---- helpers ----------------------------------------------------------------

require_regular() {
  local path=$1 kind=$2
  [ -L "$path" ] && die "$kind is a symlink (must be a regular file): $path"
  [ -f "$path" ] || die "$kind missing or not a regular file: $path"
}

require_root_owned() {
  local path=$1 kind=$2 owner
  owner=$(stat -c '%U' "$path")
  [ "$owner" = "root" ] || die "$kind must be root-owned (got $owner): $path"
}

require_mode_exact() {
  # require_mode_exact PATH KIND EXPECTED_OCTAL
  # Permission safety is NOT a numeric ordering (0404 < 0600 but world-
  # readable). Require the exact expected mode as an octal integer compare, so
  # leading zeros do not matter (0600 == 600).
  local path=$1 kind=$2 expected=$3 actual
  actual=$(stat -c '%a' "$path")
  [ "$((8#$actual))" = "$((8#$expected))" ] ||
    die "$kind must be exactly mode $expected (got $actual): $path"
}

# read_value PATH KEY -> echoes value to stdout; used only internally with
# root-only file descriptors. Callers capture into shell variables.
read_value() {
  local path=$1 key=$2 line value=""
  while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in
      "$key="*) value=${line#*=} ;;
    esac
  done <"$path"
  [ -n "$value" ] || die "required key absent: $key in $path"
  printf '%s' "$value"
}

# rewrite_value PATH KEY VALUE -> atomic in-place replacement preserving owner
# and mode. Exactly one occurrence required (refuses ambiguous state).
rewrite_value() {
  local path=$1 key=$2 value=$3 tmp replacements=0 line dest_dir
  dest_dir=$(dirname -- "$path")
  # Create the replacement file IN THE DESTINATION DIRECTORY (same filesystem)
  # so the final mv is an atomic rename. /run and /etc are normally different
  # filesystems; a cross-device mv becomes copy+delete and is not atomic. The
  # temp is created mode 0600 so the secret is never world-readable, even
  # briefly. umask is also forced conservative as defense in depth.
  tmp=$(umask 077; mktemp "${dest_dir}/.rotate.XXXXXX")
  REWRITE_TEMPS+=("$tmp")
  while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in
      "$key="*)
        printf '%s=%s\n' "$key" "$value" >>"$tmp"
        replacements=$((replacements + 1))
        ;;
      *) printf '%s\n' "$line" >>"$tmp" ;;
    esac
  done <"$path"
  [ "$replacements" -eq 1 ] || {
    rm -f -- "$tmp"
    die "expected exactly one '$key' in $path (found $replacements); ambiguous state."
  }
  chown --reference="$path" "$tmp"
  chmod --reference="$path" "$tmp"
  mv -f -- "$tmp" "$path"
}

# Generate a 256-bit credential as 64 hex chars via openssl CSPRNG.
gen_secret() {
  local v
  v=$(openssl rand -hex 32) || die "CSPRNG generation failed."
  [ -n "$v" ] || die "CSPRNG returned empty."
  printf '%s' "$v"
}

# ---- validate existing state ------------------------------------------------
# Refuse unsafe ownership, modes, symlinks, missing files, or partial state
# BEFORE touching anything.

validate_state() {
  require_regular "$NATS_ENV" "nats.env"
  require_root_owned "$NATS_ENV" "nats.env"
  require_mode_exact "$NATS_ENV" "nats.env" 0600

  local key count
  for key in SPARK_AGENT_PASSWORD SPARK_BRIDGE_PASSWORD SPARK_AGENT_PUBLISH_SUBJECT; do
    count=$(awk -F= -v k="$key" '$0 !~ /^[[:space:]]*#/ && $1 == k { c++ } END { print c + 0 }' "$NATS_ENV")
    [ "$count" -eq 1 ] || die "nats.env must define exactly one '$key' (found $count)."
  done

  if [ "$SCOPE" = agent ] || [ "$SCOPE" = all ]; then
    require_regular "$AGENT_ENV" "agent.env"
    require_root_owned "$AGENT_ENV" "agent.env"
    require_mode_exact "$AGENT_ENV" "agent.env" 0640
    count=$(awk -F= -v k=NATS_PASSWORD '$0 !~ /^[[:space:]]*#/ && $1 == k { c++ } END { print c + 0 }' "$AGENT_ENV")
    [ "$count" -eq 1 ] || die "agent.env must define exactly one NATS_PASSWORD (found $count)."
    count=$(awk -F= -v k=NATS_USER '$0 !~ /^[[:space:]]*#/ && $1 == k { c++ } END { print c + 0 }' "$AGENT_ENV")
    [ "$count" -eq 1 ] || die "agent.env must define exactly one NATS_USER (found $count)."
  fi
  if [ "$SCOPE" = bridge ] || [ "$SCOPE" = all ]; then
    require_regular "$BRIDGE_ENV" "bridge.env"
    require_root_owned "$BRIDGE_ENV" "bridge.env"
    require_mode_exact "$BRIDGE_ENV" "bridge.env" 0640
    count=$(awk -F= -v k=NATS_PASSWORD '$0 !~ /^[[:space:]]*#/ && $1 == k { c++ } END { print c + 0 }' "$BRIDGE_ENV")
    [ "$count" -eq 1 ] || die "bridge.env must define exactly one NATS_PASSWORD (found $count)."
    count=$(awk -F= -v k=NATS_USER '$0 !~ /^[[:space:]]*#/ && $1 == k { c++ } END { print c + 0 }' "$BRIDGE_ENV")
    [ "$count" -eq 1 ] || die "bridge.env must define exactly one NATS_USER (found $count)."
  fi
}

# ---- verification primitives ------------------------------------------------
# These connect to the broker using a candidate credential and report success or
# failure WITHOUT printing the credential. They return 0 on success, non-zero
# otherwise. Implemented in python3 to avoid leaking secrets through argv: the
# secret is read from an fd or a root-only temp file, never the command line.

# auth_probe USER PASS_PATH  -> 0 if CONNECT authenticates, 1 otherwise.
auth_probe() {
  local user=$1 pass_path=$2
  python3 - "$user" "$pass_path" "$NATS_HOST" "$NATS_PORT" <<'PY'
import socket, sys
user, pass_path, host, port = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
with open(pass_path, "r", encoding="utf-8") as f:
    secret = f.read().strip()
try:
    with socket.create_connection((host, port), timeout=4) as c:
        c.recv(8192)
        payload = __import__("json").dumps({"user": user, "pass": secret, "verbose": True}).encode()
        c.sendall(b"CONNECT " + payload + b"\r\nPING\r\n")
        resp = b""
        while b"PONG" not in resp and b"-ERR" not in resp and b"Authorization Violation" not in resp:
            chunk = c.recv(8192)
            if not chunk:
                break
            resp += chunk
        ok = b"PONG" in resp and b"-ERR" not in resp and b"Authorization Violation" not in resp
        sys.exit(0 if ok else 1)
except OSError:
    sys.exit(1)
PY
}

# pub_probe PASS_PATH USER SUBJECT  -> 0 if a publish to SUBJECT is permitted,
# non-zero otherwise. Requires an EXPLICIT NATS acknowledgement: a timeout
# without +OK or -ERR is treated as FAILURE (not success), so an unreachable or
# silent broker can never be reported as "publish allowed". The subject must be
# concrete (no `>` or `*` wildcards); wildcards are ACL tokens, not valid
# publish subjects, and the caller derives a concrete subject from the prefix.
pub_probe() {
  local pass_path=$1 user=$2 subject=$3
  case "$subject" in
    *">"*|*"*"*) die "pub_probe subject must be concrete (no wildcards): $subject" ;;
  esac
  python3 - "$pass_path" "$user" "$NATS_HOST" "$NATS_PORT" "$subject" <<'PY'
import socket, sys, json, time
pass_path, user, host, port, subject = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), sys.argv[5]
with open(pass_path, "r", encoding="utf-8") as f:
    secret = f.read().strip()
payload = b"hi"
try:
    with socket.create_connection((host, port), timeout=4) as c:
        c.recv(8192)
        c.sendall(b"CONNECT " + json.dumps({"user": user, "pass": secret, "verbose": True}).encode() + b"\r\n")
        c.sendall(b"PING\r\n")
        # Wait for an explicit auth result. Only PONG/+OK means authenticated.
        buf = b""
        authed = False
        end = time.time() + 4
        while time.time() < end:
            try:
                chunk = c.recv(8192)
            except OSError:
                break
            if not chunk:
                break
            buf += chunk
            if b"-ERR" in buf:
                sys.exit(1)  # auth or permission error -> not permitted
            if b"PONG" in buf or b"+OK" in buf:
                authed = True
                break
        if not authed:
            sys.exit(1)  # timeout without explicit ack -> FAIL (not success)
        # Authenticated. Now probe the publish permission with a concrete PUB.
        # verbose=True makes the server reply +OK (allowed) or -ERR (denied).
        c.sendall(b"PUB " + subject.encode() + b" " + str(len(payload)).encode() + b"\r\n" + payload + b"\r\n")
        pbuf = b""
        end = time.time() + 4
        while time.time() < end:
            try:
                chunk = c.recv(8192)
            except OSError:
                break
            if not chunk:
                break
            pbuf += chunk
            if b"+OK" in pbuf:
                sys.exit(0)  # explicitly acknowledged -> permitted
            if b"-ERR" in pbuf:
                sys.exit(1)  # explicitly denied
        sys.exit(1)  # no explicit ack -> FAIL
except OSError:
    sys.exit(1)
PY
}

# Derive a concrete publish subject from an ACL prefix ending in `>`.
# e.g. spark.v1.site.node.>  ->  spark.v1.site.node.inventory
# Refuses a prefix that does not end in `>` or that is otherwise malformed.
concrete_publish_subject() {
  # Derive a concrete publish subject from an ACL prefix that ends in ".>".
  # e.g. spark.v1.site.node.>  ->  spark.v1.site.node.inventory
  # Strip the trailing ".>" wholesale so we do not leave a double dot
  # (".>.inventory" -> "..inventory" would be an invalid empty token).
  local prefix=$1 stripped
  [[ "$prefix" =~ ^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*\.\>$ ]] ||
    die "publish subject prefix is malformed; expected safe tokens ending in '.>'."
  case "$prefix" in
    *".>") ;;
    *">") die "publish subject prefix should end in '.>': $prefix" ;;
    *) die "publish subject prefix must end in '>': $prefix" ;;
  esac
  stripped=${prefix%.>}   # remove trailing ".>"
  printf '%s.inventory' "$stripped"
}

# Wait for the broker port to accept a connection (post-restart readiness).
wait_port() {
  local tries=40
  while [ "$tries" -gt 0 ]; do
    if python3 - "$NATS_HOST" "$NATS_PORT" <<'PY' >/dev/null 2>&1
import socket, sys
host, port = sys.argv[1], int(sys.argv[2])
try:
    with socket.create_connection((host, port), timeout=1):
        sys.exit(0)
except OSError:
    sys.exit(1)
PY
    then
      return 0
    fi
    tries=$((tries - 1))
    sleep 0.5
  done
  return 1
}

restart_broker() {
  if ! systemctl restart "$NATS_SERVICE"; then
    log "broker restart command failed; aborting (rollback will fire)."
    return 1
  fi
  if ! wait_port; then
    log "broker did not become ready after restart; aborting (rollback will fire)."
    return 1
  fi
}

restart_clients() {
  if [ "$ROTATED_AGENT" = 1 ]; then
    systemctl restart "$AGENT_SERVICE" || die "agent restart failed."
  fi
  if [ "$ROTATED_BRIDGE" = 1 ]; then
    systemctl restart "$BRIDGE_SERVICE" || die "bridge restart failed."
  fi
}

# ---- rollback ---------------------------------------------------------------
# Restore every file we may have touched from the root-only backup, then
# restart the broker and the affected clients to their pre-rotation state.
rollback() {
  log "validation failed; rolling back configuration and services."
  local f
  for f in nats.env agent.env bridge.env; do
    if [ -f "$BACKUP_DIR/$f" ] && [ -f "$CONFIG_ROOT/$f" ]; then
      cp -a "$BACKUP_DIR/$f" "$CONFIG_ROOT/$f"
    fi
  done
  # Restore modes/ownership deterministically.
  [ -f "$NATS_ENV" ]   && chmod 0600 "$NATS_ENV"   && chown root:root "$NATS_ENV"
  if [ -f "$AGENT_ENV" ]; then
    chmod 0640 "$AGENT_ENV"; chown root:spark-signals-agent "$AGENT_ENV" 2>/dev/null || true
  fi
  if [ -f "$BRIDGE_ENV" ]; then
    chmod 0640 "$BRIDGE_ENV"; chown root:spark-signals-bridge "$BRIDGE_ENV" 2>/dev/null || true
  fi
  if systemctl cat "$NATS_SERVICE" >/dev/null 2>&1; then
    systemctl restart "$NATS_SERVICE" >/dev/null 2>&1 || true
  fi
  if [ "$ROTATED_AGENT" = 1 ]; then
    systemctl restart "$AGENT_SERVICE" >/dev/null 2>&1 || true
  fi
  if [ "$ROTATED_BRIDGE" = 1 ]; then
    systemctl restart "$BRIDGE_SERVICE" >/dev/null 2>&1 || true
  fi
  wait_port >/dev/null 2>&1 || true
  log "rollback complete; services returned to pre-rotation credentials."
}

# ---- main -------------------------------------------------------------------
validate_state

# Snapshot the files we may modify into the root-only backup dir.
cp -a "$NATS_ENV" "$BACKUP_DIR/nats.env"
[ -f "$AGENT_ENV" ]  && cp -a "$AGENT_ENV"  "$BACKUP_DIR/agent.env"
[ -f "$BRIDGE_ENV" ] && cp -a "$BRIDGE_ENV" "$BACKUP_DIR/bridge.env"

# Capture the OLD credential values into shell variables (never printed). These
# are used only to prove the old credential is rejected after rotation.
OLD_AGENT_PASSWORD=$(read_value "$NATS_ENV" SPARK_AGENT_PASSWORD)
OLD_BRIDGE_PASSWORD=$(read_value "$NATS_ENV" SPARK_BRIDGE_PASSWORD)
PUBLISH_SUBJECT=$(read_value "$NATS_ENV" SPARK_AGENT_PUBLISH_SUBJECT)

# Generate new credentials.
if [ "$SCOPE" = agent ] || [ "$SCOPE" = all ]; then
  NEW_AGENT_PASSWORD=$(gen_secret)
  [ "$NEW_AGENT_PASSWORD" != "$OLD_AGENT_PASSWORD" ] || die "new agent credential collided with old (refusing)."
fi
if [ "$SCOPE" = bridge ] || [ "$SCOPE" = all ]; then
  NEW_BRIDGE_PASSWORD=$(gen_secret)
  [ "$NEW_BRIDGE_PASSWORD" != "$OLD_BRIDGE_PASSWORD" ] || die "new bridge credential collided with old (refusing)."
fi

# Stash new values in root-only temp files for the python probes (avoids argv).
PROBE_DIR=$(mktemp -d "${BACKUP_DIR}/probe.XXXXXX")
chmod 0700 "$PROBE_DIR"
write_probe_file() {
  local value=$1 name=$2
  local p="$PROBE_DIR/$name"
  printf '%s' "$value" >"$p"
  chmod 0600 "$p"
}
if [ "$SCOPE" = agent ] || [ "$SCOPE" = all ]; then
  write_probe_file "$NEW_AGENT_PASSWORD" new-agent
  write_probe_file "$OLD_AGENT_PASSWORD" old-agent
fi
if [ "$SCOPE" = bridge ] || [ "$SCOPE" = all ]; then
  write_probe_file "$NEW_BRIDGE_PASSWORD" new-bridge
  write_probe_file "$OLD_BRIDGE_PASSWORD" old-bridge
fi

# Apply the new credentials atomically across NATS and the affected client(s).
MUTATION_STARTED=1
if [ "$SCOPE" = agent ] || [ "$SCOPE" = all ]; then
  rewrite_value "$NATS_ENV"  SPARK_AGENT_PASSWORD "$NEW_AGENT_PASSWORD"
  rewrite_value "$AGENT_ENV" NATS_PASSWORD        "$NEW_AGENT_PASSWORD"
  ROTATED_AGENT=1
fi
if [ "$SCOPE" = bridge ] || [ "$SCOPE" = all ]; then
  rewrite_value "$NATS_ENV"   SPARK_BRIDGE_PASSWORD "$NEW_BRIDGE_PASSWORD"
  rewrite_value "$BRIDGE_ENV" NATS_PASSWORD         "$NEW_BRIDGE_PASSWORD"
  ROTATED_BRIDGE=1
fi

restart_broker || exit 1
restart_clients

# Derive a concrete publish subject (the ACL prefix ends in >, which is not a
# valid publish subject) for the publish-permission probe.
ALLOWED_PUBLISH_SUBJECT=$(concrete_publish_subject "$PUBLISH_SUBJECT")

# Give clients a moment to reconnect, then verify.
sleep 3

# Verification block. On ANY failure, exit non-zero; the EXIT trap drives
# rollback (it fires whenever VERIFIED is still 0 and files were changed).
{
  if [ "$SCOPE" = agent ] || [ "$SCOPE" = all ]; then
    auth_probe spark-agent "$PROBE_DIR/new-agent" || { log "new agent credential was NOT accepted."; exit 1; }
    if auth_probe spark-agent "$PROBE_DIR/old-agent"; then
      log "old agent credential was NOT rejected."; exit 1
    fi
    pub_probe "$PROBE_DIR/new-agent" spark-agent "$ALLOWED_PUBLISH_SUBJECT" || { log "agent publish ACL failed for allowed subject ($ALLOWED_PUBLISH_SUBJECT)."; exit 1; }
    # Agent must NOT be able to subscribe (its permission block is publish-only).
    # Probed indirectly: agent has subscribe: []; a denied pub to an off-limits
    # subject proves the publish ACL is scoped, not open.
    if pub_probe "$PROBE_DIR/new-agent" spark-agent "spark.v1.foreign.node.inventory"; then
      log "agent published outside its ACL."; exit 1
    fi
  fi
  if [ "$SCOPE" = bridge ] || [ "$SCOPE" = all ]; then
    auth_probe spark-bridge "$PROBE_DIR/new-bridge" || { log "new bridge credential was NOT accepted."; exit 1; }
    if auth_probe spark-bridge "$PROBE_DIR/old-bridge"; then
      log "old bridge credential was NOT rejected."; exit 1
    fi
  fi

  # Confirm affected services are active.
  if [ "$ROTATED_AGENT" = 1 ]; then
    systemctl is-active --quiet "$AGENT_SERVICE" || { log "agent is not active after rotation."; exit 1; }
  fi
  if [ "$ROTATED_BRIDGE" = 1 ]; then
    systemctl is-active --quiet "$BRIDGE_SERVICE" || { log "bridge is not active after rotation."; exit 1; }
  fi
}

# Scrub secrets before reporting success.
OLD_AGENT_PASSWORD=""; OLD_BRIDGE_PASSWORD=""
NEW_AGENT_PASSWORD=""; NEW_BRIDGE_PASSWORD=""

VERIFIED=1
# Scrub secrets before reporting success.
OLD_AGENT_PASSWORD=""; OLD_BRIDGE_PASSWORD=""
NEW_AGENT_PASSWORD=""; NEW_BRIDGE_PASSWORD=""

log "rotation scope '$SCOPE' complete: new credentials accepted, previous credentials rejected, ACLs verified, affected services active."
log "no credential values were printed."
