#!/usr/bin/env bash
# install-system.sh — durable system installer for Spark Signals.
#
# Installs immutable PROGRAM artifacts (binaries, fixed-purpose helpers, service
# templates) under /usr/local, and operator-managed state (configuration and
# credentials) under /etc/spark-signals. This follows the durable-install
# pattern used by dgx-spark-inference: the live services never depend on a Git
# checkout, ignored runtime secret staging, or a Compose file mounted from a
# developer tree.
#
# Safety invariants (see docs/security-model.md):
#   * A normal install or --replace NEVER overwrites operator-managed state:
#       nats.env, agent.env, bridge.env, deployment-specific agent.toml.
#   * --replace updates ONLY repository-owned artifacts (binaries, helpers,
#     service templates, safe non-secret defaults).
#   * The installer NEVER silently generates or rotates credentials. Use
#     --initialize-credentials for first-time credential creation.
#   * The installer does NOT enable, start, stop, or restart production
#     services during a regular file installation unless --enable-services is
#     given. Even then, it enables but does not start (operator starts as a
#     separate reviewed step), EXCEPT for the documented legacy-user migration
#     path which is explicitly opt-in.
#   * Secrets are never printed, logged, passed via argv, or weakened.
#
# Usage:
#   install-system.sh [REPO_ROOT] [LEGACY_USER] [OPTIONS...]
#   install-system.sh --initialize-credentials [OPTIONS...]
#
# Options:
#   --replace               allow overwriting PROGRAM files + units
#   --initialize-credentials  create a fresh, complete credential set under
#                           /etc/spark-signals (refuses ANY existing file)
#   --reset-credentials       rebuild the complete set ONLY over PARTIAL state
#                           (refuses a complete set; regenerates all three)
#   --enable-services       enable the installed units (does not start them)
#   --no-daemon-reload      skip systemctl daemon-reload (for isolated tests)
#   --config-root DIR       default /etc/spark-signals
#   --lib-root DIR          default /usr/local/lib/spark-signals
#   --unit-root DIR         default /etc/systemd/system
#   --bin-root DIR          default /usr/local/bin
#   --state-root DIR        default /var/lib (state dir = $DIR/spark-signals)
#   --no-system-users       do not create/modify system accounts (for tests)
#   -h, --help              print this help
#
# Review this script before running it with root privileges.
set -Eeuo pipefail

CONFIG_ROOT="/etc/spark-signals"
LIB_ROOT="/usr/local/lib/spark-signals"
UNIT_ROOT="/etc/systemd/system"
BIN_ROOT="/usr/local/bin"
STATE_ROOT="/var/lib"
CREATE_SYSTEM_USERS=1
RESET_CREDS=0
REPLACE=0
INIT_CREDS=0
ENABLE_SERVICES=0
DAEMON_RELOAD=1
LEGACY_USER=""
REPO_ROOT=""

usage() { sed -n '3,46p' "$0"; }

die() { printf 'install-system.sh: %s\n' "$*" >&2; exit 1; }
note() { printf 'install-system.sh: %s\n' "$*"; }

# ---- argument parsing -------------------------------------------------------
# Positional REPO_ROOT and LEGACY_USER are accepted first for backwards
# compatibility with `install-system.sh "$PWD" "$USER"`, followed by options.
while [ $# -gt 0 ]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --replace) REPLACE=1; shift ;;
    --initialize-credentials) INIT_CREDS=1; shift ;;
    --reset-credentials) INIT_CREDS=1; RESET_CREDS=1; shift ;;
    --enable-services) ENABLE_SERVICES=1; shift ;;
    --no-daemon-reload) DAEMON_RELOAD=0; shift ;;
    --config-root) [ $# -ge 2 ] || die "--config-root requires a directory"; CONFIG_ROOT="$2"; shift 2 ;;
    --lib-root) [ $# -ge 2 ] || die "--lib-root requires a directory"; LIB_ROOT="$2"; shift 2 ;;
    --unit-root) [ $# -ge 2 ] || die "--unit-root requires a directory"; UNIT_ROOT="$2"; shift 2 ;;
    --bin-root) [ $# -ge 2 ] || die "--bin-root requires a directory"; BIN_ROOT="$2"; shift 2 ;;
    --state-root) [ $# -ge 2 ] || die "--state-root requires a directory"; STATE_ROOT="$2"; shift 2 ;;
    --no-system-users) CREATE_SYSTEM_USERS=0; shift ;;
    --*) die "unknown option: $1" ;;
    *)
      if [ -z "$REPO_ROOT" ]; then
        REPO_ROOT="$1"
      elif [ -z "$LEGACY_USER" ]; then
        LEGACY_USER="$1"
      else
        die "unexpected positional argument: $1"
      fi
      shift
      ;;
  esac
done

if [ "$(id -u)" -ne 0 ]; then
  die "run as root (for example, with sudo)."
fi

# Shell tracing would echo any secret-bearing file contents if ever sourced; the
# installer does not source secrets, but refuse tracing defensively to set the
# expectation for privileged helpers in this tree.
if [ -n "${BASH_XTRACEFD:-}" ] || [ "${-#*x}" != "${-}" ]; then
  die "shell tracing is enabled; refusing to run a privileged installer."
fi

# Resolve the source tree once, unless we are ONLY initializing credentials
# (that mode never reads the checkout).
if [ "$INIT_CREDS" = 1 ] && [ -z "$REPO_ROOT" ]; then
  REPO_ROOT_RESOLVED=""
else
  if [ -z "$REPO_ROOT" ]; then
    script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
    REPO_ROOT_RESOLVED=$(dirname -- "$script_dir")
  else
    REPO_ROOT_RESOLVED=$(cd -- "$REPO_ROOT" && pwd)
  fi
fi

NATS_ENV="$CONFIG_ROOT/nats.env"
AGENT_ENV="$CONFIG_ROOT/agent.env"
BRIDGE_ENV="$CONFIG_ROOT/bridge.env"
AGENT_TOML="$CONFIG_ROOT/agent.toml"
NATS_CONF="$CONFIG_ROOT/nats-server.conf"

state_dir="$STATE_ROOT/spark-signals"

require_regular_file() {
  local path=$1
  if [ -L "$path" ] || [ ! -f "$path" ]; then
    die "required regular file is missing or is a symlink: $path"
  fi
}

require_regular_dir() {
  local path=$1
  if [ -L "$path" ] || [ ! -d "$path" ]; then
    die "required directory is missing or is a symlink: $path"
  fi
}

# ---- service-account helpers ------------------------------------------------
create_service_user() {
  local account=$1
  if [ "$CREATE_SYSTEM_USERS" = 0 ]; then
    # Test mode: do not touch host accounts. Files will be root-owned.
    return 0
  fi
  if ! getent group "$account" >/dev/null; then
    groupadd --system "$account"
  fi
  if ! getent passwd "$account" >/dev/null; then
    useradd --system --gid "$account" --home-dir /nonexistent \
      --shell /usr/sbin/nologin "$account"
  fi
}

# Resolve the group to chown a client env file to. In test mode (no system
# users), fall back to root so we never reference a nonexistent group.
client_group() {
  local account=$1
  if [ "$CREATE_SYSTEM_USERS" = 0 ]; then
    printf 'root'
  else
    printf '%s' "$account"
  fi
}

# ---- user-manager helper (legacy migration only) ----------------------------
user_systemctl() {
  local account=$1
  shift
  local uid
  uid=$(id -u "$account")
  if [ ! -S "/run/user/$uid/bus" ]; then
    return 1
  fi
  runuser -u "$account" -- env \
    XDG_RUNTIME_DIR="/run/user/$uid" \
    DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/$uid/bus" \
    systemctl --user "$@"
}

# ===========================================================================
# --initialize-credentials mode
# ===========================================================================
# Creates a fresh, complete credential set directly under CONFIG_ROOT using a
# CSPRNG. Refuses to overwrite an existing complete set. Operates only on
# installed state; never reads the checkout, never prints values, writes
# atomically with explicit ownership and permissions.
initialize_credentials() {
  note "initializing credentials under $CONFIG_ROOT"

  [ ! -L "$CONFIG_ROOT" ] || die "configuration root is a symlink; refusing: $CONFIG_ROOT"
  [ ! -e "$CONFIG_ROOT" ] || [ -d "$CONFIG_ROOT" ] ||
    die "configuration root exists but is not a directory: $CONFIG_ROOT"
  install -d -o root -g root -m 0755 "$CONFIG_ROOT"

  # Refuse regular, dangling, and non-regular destination aliases before
  # generating any secret material. The normal-install preflight is not reached
  # in credential-only modes.
  local secret_path
  for secret_path in "$NATS_ENV" "$AGENT_ENV" "$BRIDGE_ENV"; do
    [ ! -L "$secret_path" ] || die "credential destination is a symlink; refusing: $secret_path"
    [ ! -e "$secret_path" ] || [ -f "$secret_path" ] ||
      die "credential destination exists but is not a regular file: $secret_path"
  done

  # Enumerate which secret files already exist.
  local existing=()
  [ -f "$NATS_ENV" ]   && existing+=("nats.env")
  [ -f "$AGENT_ENV" ]  && existing+=("agent.env")
  [ -f "$BRIDGE_ENV" ] && existing+=("bridge.env")

  if [ "${#existing[@]}" -eq 3 ]; then
    # A complete set exists. Initialization NEVER overwrites a complete set,
    # even in reset mode. To rebuild deliberately, the operator must remove the
    # files explicitly first (a reviewed reset/restore operation).
    die "a complete credential set already exists (${existing[*]}). --initialize-credentials and --reset-credentials never overwrite a complete set; remove the files deliberately to rebuild."
  fi

  if [ "${#existing[@]}" -ge 1 ]; then
    # Partial state (1 or 2 files). Only the dedicated reset mode may proceed,
    # and only to REBUILD the complete set from scratch (it does not merge).
    if [ "$RESET_CREDS" = 0 ]; then
      die "partial credential state found (${existing[*]}). Refusing to initialize over a partial set. Inspect the files, then either complete them via your operator process or rebuild with --reset-credentials (which regenerates all three)."
    fi
    note "RESET MODE: rebuilding the complete credential set over partial state (${existing[*]}). All three files will be regenerated; existing values are NOT preserved."
  fi

  # Require SPARK_AGENT_PUBLISH_SUBJECT to be supplied by the operator (via env
  # or --publish-subject), since it is deployment-specific and not a secret.
  local publish_subject="${SPARK_AGENT_PUBLISH_SUBJECT:-${PUBLISH_SUBJECT:-}}"
  [ -n "$publish_subject" ] || die "set SPARK_AGENT_PUBLISH_SUBJECT (e.g. spark.v1.<site>.<node>.>) before initializing credentials."
  [[ "$publish_subject" =~ ^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*\.\>$ ]] ||
    die "SPARK_AGENT_PUBLISH_SUBJECT must be a concrete token prefix ending in '.>' (for example spark.v1.site.node.>)."

  local agent_password bridge_password agent_group bridge_group
  agent_password=$(openssl rand -hex 32) || die "CSPRNG failed for agent credential."
  bridge_password=$(openssl rand -hex 32) || die "CSPRNG failed for bridge credential."
  if [ -z "$agent_password" ] || [ -z "$bridge_password" ]; then
    die "CSPRNG returned an empty value."
  fi
  [ "$agent_password" != "$bridge_password" ] || die "credentials collided; refusing."

  # Ensure service groups exist so we can chown the client env files.
  create_service_user spark-signals-agent
  create_service_user spark-signals-bridge
  agent_group=$(client_group spark-signals-agent)
  bridge_group=$(client_group spark-signals-bridge)

  # Atomic writes via temp files in the same directory, then rename.
  local tmp_nats tmp_agent tmp_bridge
  tmp_nats=$(mktemp "${CONFIG_ROOT}/.nats.env.XXXXXX")
  tmp_agent=$(mktemp "${CONFIG_ROOT}/.agent.env.XXXXXX")
  tmp_bridge=$(mktemp "${CONFIG_ROOT}/.bridge.env.XXXXXX")
  chmod 0600 "$tmp_nats" "$tmp_agent" "$tmp_bridge"

  cleanup_init() {  # shellcheck disable=SC2317 # invoked via trap below
    rm -f -- "$tmp_nats" "$tmp_agent" "$tmp_bridge"
  }
  trap cleanup_init EXIT

  {
    printf '# Spark Signals NATS broker secrets. Root-owned, mode 0600.\n'
    printf '# Generated by install-system.sh --initialize-credentials.\n'
    printf '# Values are NEVER printed by any production script.\n'
    printf 'SPARK_AGENT_PASSWORD=%s\n' "$agent_password"
    printf 'SPARK_BRIDGE_PASSWORD=%s\n' "$bridge_password"
    printf 'SPARK_AGENT_PUBLISH_SUBJECT=%s\n' "$publish_subject"
  } >"$tmp_nats"

  {
    printf '# Spark Signals agent environment. Root:spark-signals-agent, mode 0640.\n'
    printf '# The agent reads NATS_URL/NATS_USER/NATS_PASSWORD from here.\n'
    printf '# Set SPARK_SITE and SPARK_NODE to this deployment identity.\n'
    printf 'NATS_URL=nats://127.0.0.1:4222\n'
    printf 'NATS_USER=spark-agent\n'
    printf 'NATS_PASSWORD=%s\n' "$agent_password"
  } >"$tmp_agent"

  {
    printf '# Spark Signals bridge environment. Root:spark-signals-bridge, mode 0640.\n'
    printf '# The bridge subscribes to spark.v1.> and exports OTLP.\n'
    printf 'NATS_URL=nats://127.0.0.1:4222\n'
    printf 'NATS_USER=spark-bridge\n'
    printf 'NATS_PASSWORD=%s\n' "$bridge_password"
  } >"$tmp_bridge"

  # Scrub secrets from shell before installs that might log.
  agent_password=""; bridge_password=""

  install -o root -g root -m 0600 "$tmp_nats" "$NATS_ENV"
  install -o root -g "$agent_group" -m 0640 "$tmp_agent" "$AGENT_ENV"
  install -o root -g "$bridge_group" -m 0640 "$tmp_bridge" "$BRIDGE_ENV"
  rm -f -- "$tmp_nats" "$tmp_agent" "$tmp_bridge"
  trap - EXIT

  note "credentials written: $NATS_ENV (0600), $AGENT_ENV (0640), $BRIDGE_ENV (0640). No values were printed."
  note "next: install the server config and units (re-run without --initialize-credentials), then enable spark-signals-nats.service."
}

# ===========================================================================
# Normal / --replace install
# ===========================================================================

validate_source_tree() {
  require_regular_dir "$REPO_ROOT_RESOLVED"
  # Binaries.
  require_regular_file "$REPO_ROOT_RESOLVED/target/release/spark-agent"
  require_regular_file "$REPO_ROOT_RESOLVED/target/release/spark-otel-bridge"
  # Fixed-purpose helpers.
  require_regular_file "$REPO_ROOT_RESOLVED/deploy/lib/nats-run.sh"
  require_regular_file "$REPO_ROOT_RESOLVED/deploy/lib/rotate-nats-credentials.sh"
  # Service templates.
  require_regular_file "$REPO_ROOT_RESOLVED/deploy/systemd/spark-agent.service"
  require_regular_file "$REPO_ROOT_RESOLVED/deploy/systemd/spark-otel-bridge.service"
  require_regular_file "$REPO_ROOT_RESOLVED/deploy/systemd/spark-signals-nats.service"
  # Tracked, non-secret defaults.
  require_regular_file "$REPO_ROOT_RESOLVED/deploy/nats/nats-server.conf"
  require_regular_file "$REPO_ROOT_RESOLVED/deploy/example-config/agent.toml"
  require_regular_dir "$REPO_ROOT_RESOLVED/deploy/hardware-capabilities"
  require_regular_dir "$REPO_ROOT_RESOLVED/deploy/signal-policies"

  # Hardware-capability and signal-policy profiles must be regular TOML files.
  shopt -s nullglob
  local profiles=( "$REPO_ROOT_RESOLVED"/deploy/hardware-capabilities/*.toml )
  local policies=( "$REPO_ROOT_RESOLVED"/deploy/signal-policies/*.toml )
  shopt -u nullglob
  [ "${#profiles[@]}" -gt 0 ] || die "no hardware capability profiles found."
  [ "${#policies[@]}" -gt 0 ] || die "no signal policy files found."
  local f
  for f in "${profiles[@]}" "${policies[@]}"; do require_regular_file "$f"; done
}

install_program_tree() {
  # Binaries -> BIN_ROOT (default /usr/local/bin).
  install -d -o root -g root -m 0755 "$BIN_ROOT"
  install -m 0755 "$REPO_ROOT_RESOLVED/target/release/spark-agent" "$BIN_ROOT/spark-agent"
  install -m 0755 "$REPO_ROOT_RESOLVED/target/release/spark-otel-bridge" "$BIN_ROOT/spark-otel-bridge"

  # Fixed-purpose helpers -> /usr/local/lib/spark-signals (root-owned, 0755)
  install -d -o root -g root -m 0755 "$LIB_ROOT"
  install -o root -g root -m 0755 \
    "$REPO_ROOT_RESOLVED/deploy/lib/nats-run.sh" \
    "$LIB_ROOT/nats-run.sh"
  install -o root -g root -m 0755 \
    "$REPO_ROOT_RESOLVED/deploy/lib/rotate-nats-credentials.sh" \
    "$LIB_ROOT/rotate-nats-credentials.sh"
}

install_units() {
  install -d -o root -g root -m 0755 "$UNIT_ROOT"
  install -o root -g root -m 0644 \
    "$REPO_ROOT_RESOLVED/deploy/systemd/spark-signals-nats.service" \
    "$UNIT_ROOT/spark-signals-nats.service"
  install -o root -g root -m 0644 \
    "$REPO_ROOT_RESOLVED/deploy/systemd/spark-agent.service" \
    "$UNIT_ROOT/spark-agent.service"
  install -o root -g root -m 0644 \
    "$REPO_ROOT_RESOLVED/deploy/systemd/spark-otel-bridge.service" \
    "$UNIT_ROOT/spark-otel-bridge.service"
  if [ "$DAEMON_RELOAD" = 1 ]; then
    systemctl daemon-reload
  fi
}

install_operator_config() {
  # Operator-managed directory: root-owned and non-writable by other users.
  install -d -o root -g root -m 0755 "$CONFIG_ROOT"

  # Refuse any symlinked operator secret/config file unconditionally, before
  # existence checks (a dangling symlink would otherwise be treated as absent).
  for spath in "$NATS_ENV" "$AGENT_ENV" "$BRIDGE_ENV" "$AGENT_TOML"; do
    [ -e "$spath" ] || [ -L "$spath" ] || continue
    [ -L "$spath" ] && die "operator file is a symlink; refusing to proceed: $spath"
  done

  # Service accounts + state dir.
  create_service_user spark-signals-agent
  create_service_user spark-signals-bridge
  if [ "$CREATE_SYSTEM_USERS" = 1 ]; then
    install -d -o spark-signals-agent -g spark-signals-agent -m 0750 "$state_dir"
    for device_group in video render; do
      if getent group "$device_group" >/dev/null; then
        usermod --append --groups "$device_group" spark-signals-agent
      fi
    done
  else
    install -d -o root -g root -m 0750 "$state_dir"
  fi

  # Hardware-capability profiles: repository-owned defaults. Replaced on each
  # install (these are not operator secrets).
  local cap_cfg="$CONFIG_ROOT/hardware-capabilities"
  install -d -o root -g root -m 0755 "$cap_cfg"
  find "$cap_cfg" -mindepth 1 -maxdepth 1 -type f -name '*.toml' -delete
  shopt -s nullglob
  local profiles=( "$REPO_ROOT_RESOLVED"/deploy/hardware-capabilities/*.toml )
  shopt -u nullglob
  install -o root -g root -m 0644 "${profiles[@]}" "$cap_cfg/"

  # Signal policies: repository-owned defaults.
  local pol_cfg="$CONFIG_ROOT/signal-policies"
  install -d -o root -g root -m 0755 "$pol_cfg"
  find "$pol_cfg" -mindepth 1 -maxdepth 1 -type f -name '*.toml' -delete
  shopt -s nullglob
  local policies=( "$REPO_ROOT_RESOLVED"/deploy/signal-policies/*.toml )
  shopt -u nullglob
  install -o root -g root -m 0644 "${policies[@]}" "$pol_cfg/"

  # NATS server config: repository-owned (ACLs + variable refs, no secrets).
  # This is the file nats-run.sh mounts read-only. Replacing it eliminates the
  # configuration drift between the checked-in ACLs and an older mounted copy.
  install -o root -g root -m 0644 \
    "$REPO_ROOT_RESOLVED/deploy/nats/nats-server.conf" "$NATS_CONF"

  # deployment-specific agent.toml: operator-owned. Seed from the example ONLY
  # if absent; NEVER overwrite on a normal or --replace install.
  if [ ! -f "$AGENT_TOML" ]; then
    install -o root -g root -m 0644 \
      "$REPO_ROOT_RESOLVED/deploy/example-config/agent.toml" "$AGENT_TOML"
    note "seeded $AGENT_TOML from the tracked example (edit it for this host)."
  else
    note "preserved operator-owned $AGENT_TOML."
  fi

  # Secret env files: NEVER created or overwritten by a normal install. If any
  # are absent, tell the operator how to create them safely.
  local missing=()
  [ -f "$NATS_ENV" ]   || missing+=("nats.env")
  [ -f "$AGENT_ENV" ]  || missing+=("agent.env")
  [ -f "$BRIDGE_ENV" ] || missing+=("bridge.env")
  if [ "${#missing[@]}" -eq 3 ]; then
    note "secret env file(s) absent: ${missing[*]}."
    note "create them with: sudo SPARK_AGENT_PUBLISH_SUBJECT='spark.v1.<site>.<node>.>' $0 --initialize-credentials"
  elif [ "${#missing[@]}" -gt 0 ]; then
    die "partial credential state detected (missing: ${missing[*]}); refusing installation."
  else
    note "preserved operator-owned secret env files (not overwritten)."
    validate_installed_secret_state
  fi
}

# Defense-in-depth: if operator secrets are present, verify they are still
# root-owned and correctly permissioned. We do NOT fix them silently; we report.
validate_installed_secret_state() {
  # Refuse (do not warn over) unsafe operator secret state: symlinks, wrong
  # owner, or wrong mode. The installer never modifies these files, so an unsafe
  # state must stop the install for explicit operator action.
  local path kind owner group mode want_group want_mode rest spec
  for triple in \
    "$NATS_ENV:nats.env:root:0600" \
    "$AGENT_ENV:agent.env:$(client_group spark-signals-agent):0640" \
    "$BRIDGE_ENV:bridge.env:$(client_group spark-signals-bridge):0640"; do
    path=${triple%%:*}
    rest=${triple#*:}
    kind=${rest%%:*}
    rest=${rest#*:}
    want_group=${rest%%:*}
    want_mode=${rest##*:}
    # A symlink (even a dangling one) is refused BEFORE the -e existence test,
    # because -e is false for a dangling symlink and would otherwise skip the
    # check.
    [ -L "$path" ] && die "$kind is a symlink; refusing to proceed: $path"
    [ -e "$path" ] || continue
    owner=$(stat -c '%U' "$path")
    group=$(stat -c '%G' "$path")
    mode=$(stat -c '%a' "$path")
    [ "$owner" = root ] || die "$kind owner is '$owner' (expected root); refusing: $path"
    [ "$group" = "$want_group" ] || die "$kind group is '$group' (expected $want_group); refusing: $path"
    # Compare modes as octal integers so leading zeros do not matter (0600==600).
    [ "$((8#$mode))" = "$((8#$want_mode))" ] || die "$kind mode is $mode (expected $want_mode); refusing: $path"
  done

  # A complete credential *file set* can still be semantically incomplete or
  # inconsistent (for example, a legacy nats.env without the publish subject).
  # Refuse that state before changing PROGRAM artifacts so cutover cannot fail
  # only after the old broker has been stopped.
  local key count value
  for spec in \
    "$NATS_ENV:SPARK_AGENT_PASSWORD" \
    "$NATS_ENV:SPARK_BRIDGE_PASSWORD" \
    "$NATS_ENV:SPARK_AGENT_PUBLISH_SUBJECT" \
    "$AGENT_ENV:NATS_URL" \
    "$AGENT_ENV:NATS_USER" \
    "$AGENT_ENV:NATS_PASSWORD" \
    "$BRIDGE_ENV:NATS_URL" \
    "$BRIDGE_ENV:NATS_USER" \
    "$BRIDGE_ENV:NATS_PASSWORD"; do
    path=${spec%%:*}
    key=${spec##*:}
    count=$(awk -F= -v k="$key" '$0 !~ /^[[:space:]]*#/ && $1 == k { c++ } END { print c + 0 }' "$path")
    [ "$count" -eq 1 ] ||
      die "$(basename "$path") must define exactly one '$key' (found $count); refusing before installation."
    value=$(awk -F= -v k="$key" '$0 !~ /^[[:space:]]*#/ && $1 == k { sub("^[^=]*=", ""); print; exit }' "$path")
    [ -n "$value" ] ||
      die "$(basename "$path") defines an empty '$key'; refusing before installation."
  done

  local broker_agent broker_bridge client_agent client_bridge publish_subject
  local agent_user bridge_user site_count node_count site node expected_subject
  broker_agent=$(awk -F= '$1=="SPARK_AGENT_PASSWORD"{sub("^[^=]*=", ""); print; exit}' "$NATS_ENV")
  broker_bridge=$(awk -F= '$1=="SPARK_BRIDGE_PASSWORD"{sub("^[^=]*=", ""); print; exit}' "$NATS_ENV")
  client_agent=$(awk -F= '$1=="NATS_PASSWORD"{sub("^[^=]*=", ""); print; exit}' "$AGENT_ENV")
  client_bridge=$(awk -F= '$1=="NATS_PASSWORD"{sub("^[^=]*=", ""); print; exit}' "$BRIDGE_ENV")
  agent_user=$(awk -F= '$1=="NATS_USER"{sub("^[^=]*=", ""); print; exit}' "$AGENT_ENV")
  bridge_user=$(awk -F= '$1=="NATS_USER"{sub("^[^=]*=", ""); print; exit}' "$BRIDGE_ENV")
  publish_subject=$(awk -F= '$1=="SPARK_AGENT_PUBLISH_SUBJECT"{sub("^[^=]*=", ""); print; exit}' "$NATS_ENV")

  [ "$broker_agent" = "$client_agent" ] ||
    die "agent credential differs between nats.env and agent.env; refusing before installation."
  [ "$broker_bridge" = "$client_bridge" ] ||
    die "bridge credential differs between nats.env and bridge.env; refusing before installation."
  [ "$agent_user" = spark-agent ] ||
    die "agent.env NATS_USER must be 'spark-agent'; refusing before installation."
  [ "$bridge_user" = spark-bridge ] ||
    die "bridge.env NATS_USER must be 'spark-bridge'; refusing before installation."
  [[ "$publish_subject" =~ ^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*\.\>$ ]] ||
    die "nats.env SPARK_AGENT_PUBLISH_SUBJECT is malformed; refusing before installation."

  # If an explicit agent identity is present, require the complete pair and
  # prove that the broker ACL matches it. If neither is present, the operator
  # must still verify the running agent's effective defaults during migration.
  site_count=$(awk -F= '$1=="SPARK_SITE"{c++} END {print c+0}' "$AGENT_ENV")
  node_count=$(awk -F= '$1=="SPARK_NODE"{c++} END {print c+0}' "$AGENT_ENV")
  if [ "$site_count" -ne 0 ] || [ "$node_count" -ne 0 ]; then
    if [ "$site_count" -ne 1 ] || [ "$node_count" -ne 1 ]; then
      die "agent.env must define exactly one SPARK_SITE and SPARK_NODE together; refusing before installation."
    fi
    site=$(awk -F= '$1=="SPARK_SITE"{sub("^[^=]*=", ""); print; exit}' "$AGENT_ENV")
    node=$(awk -F= '$1=="SPARK_NODE"{sub("^[^=]*=", ""); print; exit}' "$AGENT_ENV")
    if ! [[ "$site" =~ ^[A-Za-z0-9_-]+$ ]] ||
       ! [[ "$node" =~ ^[A-Za-z0-9_-]+$ ]]; then
      die "agent.env SPARK_SITE/SPARK_NODE contains an unsafe NATS subject component."
    fi
    expected_subject="spark.v1.$site.$node.>"
    [ "$publish_subject" = "$expected_subject" ] ||
      die "nats.env publish subject does not match agent.env SPARK_SITE/SPARK_NODE; refusing before installation."
  fi

  # Scrub captured credential values before returning.
  value=""; broker_agent=""; broker_bridge=""; client_agent=""; client_bridge=""
}

# Validate operator state before installing or replacing any PROGRAM artifact.
# Empty credential state is valid for a first install; a complete set is
# validated; a one- or two-file partial set is always refused.
preflight_operator_state() {
  [ ! -L "$CONFIG_ROOT" ] || die "configuration root is a symlink; refusing: $CONFIG_ROOT"
  [ ! -e "$CONFIG_ROOT" ] || [ -d "$CONFIG_ROOT" ] ||
    die "configuration root exists but is not a directory: $CONFIG_ROOT"

  local path present=0
  for path in "$NATS_ENV" "$AGENT_ENV" "$BRIDGE_ENV" "$AGENT_TOML"; do
    [ ! -L "$path" ] || die "operator file is a symlink; refusing: $path"
    [ ! -e "$path" ] || [ -f "$path" ] ||
      die "operator path exists but is not a regular file: $path"
  done
  [ -f "$NATS_ENV" ] && present=$((present + 1))
  [ -f "$AGENT_ENV" ] && present=$((present + 1))
  [ -f "$BRIDGE_ENV" ] && present=$((present + 1))
  case "$present" in
    0) ;;
    3) validate_installed_secret_state ;;
    *) die "partial credential state detected ($present of 3 files present); refusing before installation." ;;
  esac
}

# ---- existing-target safety -------------------------------------------------
check_existing_program() {
  # Refuse to overwrite PROGRAM targets unless --replace is given.
  local conflicts=()
  [ -f "$BIN_ROOT/spark-agent" ] && conflicts+=("$BIN_ROOT/spark-agent")
  [ -f "$BIN_ROOT/spark-otel-bridge" ] && conflicts+=("$BIN_ROOT/spark-otel-bridge")
  [ -f "$LIB_ROOT/nats-run.sh" ] && conflicts+=("$LIB_ROOT/nats-run.sh")
  [ -f "$LIB_ROOT/rotate-nats-credentials.sh" ] && conflicts+=("$LIB_ROOT/rotate-nats-credentials.sh")
  [ -f "$UNIT_ROOT/spark-signals-nats.service" ] && conflicts+=("spark-signals-nats.service")
  [ -f "$UNIT_ROOT/spark-agent.service" ] && conflicts+=("spark-agent.service")
  [ -f "$UNIT_ROOT/spark-otel-bridge.service" ] && conflicts+=("spark-otel-bridge.service")
  if [ "${#conflicts[@]}" -gt 0 ] && [ "$REPLACE" = 0 ]; then
    die "existing program target(s): ${conflicts[*]}. Re-run with --replace to update repository-owned artifacts (operator secrets/config are still preserved)."
  fi
}

# ---- legacy user-service migration (explicit opt-in) ------------------------
migrate_legacy_user() {
  [ -n "$LEGACY_USER" ] || return 0
  if ! id "$LEGACY_USER" >/dev/null 2>&1; then
    die "legacy service user does not exist: $LEGACY_USER"
  fi
  local legacy_uid
  legacy_uid=$(id -u "$LEGACY_USER")
  if [ ! -S "/run/user/$legacy_uid/bus" ]; then
    die "legacy user manager unavailable for $LEGACY_USER; log in as that user and disable its units first."
  fi
  note "disabling legacy user units for $LEGACY_USER (this stops the user-scoped services)."
  user_systemctl "$LEGACY_USER" disable --now spark-agent.service >/dev/null 2>&1 || true
  user_systemctl "$LEGACY_USER" disable --now spark-otel-bridge.service >/dev/null 2>&1 || true
  note "legacy user units disabled for $LEGACY_USER."
}

# ---- enable (no start) ------------------------------------------------------
enable_units() {
  [ "$ENABLE_SERVICES" = 1 ] || return 0
  note "enabling installed units (not starting them)."
  systemctl enable spark-signals-nats.service
  systemctl enable spark-agent.service
  systemctl enable spark-otel-bridge.service || \
    note "bridge unit enabled state unchanged (it may be intentionally disabled until bridge.env is configured)."
  note "units enabled. Start them as a separate reviewed step, e.g.:"
  note "  sudo systemctl start spark-signals-nats.service"
  note "  sudo systemctl start spark-agent.service spark-otel-bridge.service"
}

# ===========================================================================
# dispatch
# ===========================================================================

if [ "$INIT_CREDS" = 1 ]; then
  # Credential initialization never reads the checkout and never touches units.
  initialize_credentials
  exit 0
fi

validate_source_tree
check_existing_program
preflight_operator_state

print_plan() {
  cat <<EOF
=== Spark Signals install plan ===
  mode           : install$( [ "$REPLACE" = 1 ] && printf ' + --replace' )$( [ "$ENABLE_SERVICES" = 1 ] && printf ' + --enable-services' )
  source tree    : $REPO_ROOT_RESOLVED
  config root    : $CONFIG_ROOT   (operator state + credentials)
  lib root       : $LIB_ROOT      (fixed-purpose helpers)
  unit root      : $UNIT_ROOT     (systemd units)
  bin root       : $BIN_ROOT      (installed binaries)
  state root     : $STATE_ROOT    (state dir = $STATE_ROOT/spark-signals)
  system users   : $([ "$CREATE_SYSTEM_USERS" = 1 ] && echo created || echo "skipped (--no-system-users)")
  operator state preserved: nats.env agent.env bridge.env agent.toml
  repository-owned artifacts updated: binaries, helpers, units, nats-server.conf,
    hardware-capabilities/*, signal-policies/*
EOF
}
print_plan

install_program_tree
install_units
install_operator_config
migrate_legacy_user
enable_units

cat <<EOF

Spark Signals installed. PROGRAM artifacts are under /usr/local; operator state
is under $CONFIG_ROOT. Production services have NOT been started by this install.
Next steps (review each before running):
  - Initialize credentials if not already present:
      sudo SPARK_AGENT_PUBLISH_SUBJECT='spark.v1.<site>.<node>.>' \\
        $0 --initialize-credentials
  - Enable (if not done with --enable-services):
      sudo systemctl enable spark-signals-nats.service \\
        spark-agent.service spark-otel-bridge.service
  - Start, in dependency order:
      sudo systemctl start spark-signals-nats.service
      sudo systemctl start spark-agent.service spark-otel-bridge.service
  - Rotate both credentials after migration:
      sudo $LIB_ROOT/rotate-nats-credentials.sh all
See docs/operations.md and docs/migration-compose-to-systemd.md for the full
procedure, including rollback.
EOF
