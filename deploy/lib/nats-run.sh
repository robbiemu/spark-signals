#!/usr/bin/env bash
# nats-run.sh — fixed-purpose production launcher for the Spark Signals NATS
# Core broker.
#
# Installed under /usr/local/lib/spark-signals/nats-run.sh and invoked by
# spark-signals-nats.service. It is deliberately narrow: it validates the
# installed configuration under /etc/spark-signals, refuses unsafe ownership,
# permissions, symlinks, missing files, or partial credential state, then
# renders a concrete server configuration (substituting the secrets from
# nats.env into a root-only ephemeral file under /run) and starts the pinned,
# immutable NATS container as "spark-signals-nats".
#
# Design notes (see docs/security-model.md and docs/nats-credentials.md):
#   * Secrets are read from /etc/spark-signals/nats.env (root-owned, 0600) and
#     substituted into the rendered config. They never appear in argv, in the
#     container's inspect-visible Environment array, or in logs. The rendered
#     config is root-owned, mode 0600, under /run (tmpfs), and removed on exit.
#   * The NATS image is pinned by exact digest. A floating tag is refused.
#   * The client port is bound to loopback only.
#   * systemd owns restart supervision; the container is started with
#     --restart=no so Docker and systemd never compete.
#   * A pre-existing container named "spark-signals-nats" is only removed when
#     it is the Spark Signals NATS image; an unexpected image is refused.
#
# NATS server config variable substitution ($VAR) is intentionally NOT relied
# upon: it is version-dependent and unreliable for authorization password
# values. The launcher performs the substitution itself into a private file.
#
# This script does not pull images, rotate credentials, or modify /etc state.
set -Eeuo pipefail

CONFIG_ROOT="${SPARK_SIGNALS_CONFIG_ROOT:-/etc/spark-signals}"

NATS_CONF_TEMPLATE="$CONFIG_ROOT/nats-server.conf"
NATS_ENV="$CONFIG_ROOT/nats.env"
CONTAINER_NAME="${SPARK_SIGNALS_NATS_CONTAINER:-spark-signals-nats}"
HOST_PORT="${SPARK_SIGNALS_NATS_PORT:-4222}"
# Ownership label applied to the production container so the takeover check
# only removes a container this launcher actually manages (not any unrelated
# NATS container that happens to use the pinned image).
MANAGED_LABEL="spark-signals.managed=true"

# Pinned, immutable image reference. The digest is the production identity of
# the broker image; the floating tag is informational only. Update it through
# the documented image-digest procedure (docs/operations.md), not by editing
# the tag in place. See CHANGELOG for the current provenance.
NATS_IMAGE="nats@sha256:c11af972c99ae542de8925e6a7d9c533aa1eb039660420d2074beed6089b3bf0"

# Root-only ephemeral workspace for the rendered config. /run is tmpfs on most
# hosts, never backed up, and not world-traversable beyond its default 0755
# (we lock our subdir to 0700).
# Literal $SPARK_* markers we substitute in the template. Defined as
# variables so the literal dollar-sign is unambiguous (not shell expansion).
M_AGENT_PASSWORD="\$SPARK_AGENT_PASSWORD"
M_BRIDGE_PASSWORD="\$SPARK_BRIDGE_PASSWORD"
M_PUBLISH_SUBJECT="\$SPARK_AGENT_PUBLISH_SUBJECT"

RUN_DIR=""
RENDERED_CONF=""

log() { printf 'nats-run: %s\n' "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

cleanup() {  # shellcheck disable=SC2317 # invoked via trap below
  if [[ "${RUN_DIR:-}" == /run/spark-signals-nats.* ]]; then
    rm -rf -- "$RUN_DIR"
  fi
}

# This helper reads root-owned secrets and controls a Docker container. Refuse
# tracing and non-root execution before creating runtime state.
if [ -n "${BASH_XTRACEFD:-}" ] || [ "${-#*x}" != "${-}" ]; then
  die "shell tracing is enabled; refusing to handle credentials."
fi
[ "$(id -u)" -eq 0 ] || die "must run as root."

RUN_DIR="$(mktemp -d /run/spark-signals-nats.XXXXXX)"
trap cleanup EXIT
chmod 0700 "$RUN_DIR"
RENDERED_CONF="$RUN_DIR/nats-server.conf"

# ---- prerequisite validation -------------------------------------------------
require_regular() {
  local path=$1 kind=$2
  if [ -L "$path" ]; then
    die "$kind is a symlink and must be a regular file: $path"
  fi
  if [ ! -f "$path" ]; then
    die "$kind is missing or not a regular file: $path"
  fi
}

require_root_owned() {
  local path=$1 kind=$2 owner
  owner=$(stat -c '%U' "$path" 2>/dev/null || stat -f '%Su' "$path")
  [ "$owner" = "root" ] || die "$kind must be root-owned (got $owner): $path"
}

require_mode_exact() {
  # require_mode_exact PATH KIND EXPECTED_OCTAL
  # Permission safety is NOT a numeric ordering: mode 0404 is numerically below
  # 0600 but is world-readable. Require the EXACT expected mode (as an octal
  # integer compare, so leading zeros do not matter: 0600 == 600).
  local path=$1 kind=$2 expected=$3 actual
  actual=$(stat -c '%a' "$path" 2>/dev/null || stat -f '%Lp' "$path")
  [ "$((8#$actual))" = "$((8#$expected))" ] ||
    die "$kind must be exactly mode $expected (got $actual): $path"
}

validate_config() {
  require_regular "$NATS_CONF_TEMPLATE" "nats-server.conf"
  require_regular "$NATS_ENV" "nats.env"
  require_root_owned "$NATS_CONF_TEMPLATE" "nats-server.conf"
  require_root_owned "$NATS_ENV" "nats.env"
  require_mode_exact "$NATS_ENV" "nats.env" 0600
  require_mode_exact "$NATS_CONF_TEMPLATE" "nats-server.conf" 0644

  # Required credential/ACL variables (values never printed).
  local key count
  for key in SPARK_AGENT_PASSWORD SPARK_BRIDGE_PASSWORD SPARK_AGENT_PUBLISH_SUBJECT; do
    count=$(awk -F= -v k="$key" '$0 !~ /^[[:space:]]*#/ && $1 == k { c++ } END { print c + 0 }' "$NATS_ENV")
    [ "$count" -eq 1 ] || die "nats.env must define exactly one '$key' (found $count)"
  done

  # Reject empty values (a partial/blank credential set is unsafe to start on).
  local empty
  empty=$(awk -F= '
    $0 !~ /^[[:space:]]*#/ &&
    ($1=="SPARK_AGENT_PASSWORD" || $1=="SPARK_BRIDGE_PASSWORD" || $1=="SPARK_AGENT_PUBLISH_SUBJECT") &&
    length($2)==0 { print 1 }
  ' "$NATS_ENV")
  [ -z "$empty" ] || die "nats.env defines an empty required value; refusing to start with partial credentials"

  # The template must reference the variables we will substitute. This catches
  # drift (e.g., a template that hardcodes passwords) before start.
  local m
  for m in "$M_AGENT_PASSWORD" "$M_BRIDGE_PASSWORD" "$M_PUBLISH_SUBJECT"; do
    if ! grep -qF "$m" "$NATS_CONF_TEMPLATE"; then
      die "nats-server.conf does not reference $m; cannot render credentials."
    fi
  done
}

# ---- render the concrete config ---------------------------------------------
# Substitute $SPARK_* references with the secret values read from nats.env. The
# rendered file is root-owned, mode 0600, in the root-only /run workspace. We
# use awk with literal string replacement (gsub on a fixed string) so the
# values are inserted verbatim regardless of shell/regex special characters.
render_config() {
  # Read each required value into a shell variable WITHOUT printing it.
  local agent_password bridge_password publish_subject
  local rendered_agent_password rendered_bridge_password rendered_publish_subject
  agent_password=$(awk -F= '$1=="SPARK_AGENT_PASSWORD"{sub(/^SPARK_AGENT_PASSWORD=/,""); print; exit}' "$NATS_ENV")
  bridge_password=$(awk -F= '$1=="SPARK_BRIDGE_PASSWORD"{sub(/^SPARK_BRIDGE_PASSWORD=/,""); print; exit}' "$NATS_ENV")
  publish_subject=$(awk -F= '$1=="SPARK_AGENT_PUBLISH_SUBJECT"{sub(/^SPARK_AGENT_PUBLISH_SUBJECT=/,""); print; exit}' "$NATS_ENV")
  [ -n "$agent_password" ] || die "SPARK_AGENT_PASSWORD is empty after read."
  [ -n "$bridge_password" ] || die "SPARK_BRIDGE_PASSWORD is empty after read."
  [ -n "$publish_subject" ] || die "SPARK_AGENT_PUBLISH_SUBJECT is empty after read."
  [[ "$agent_password" =~ ^[A-Za-z0-9_-]+$ ]] ||
    die "SPARK_AGENT_PASSWORD contains characters that cannot be rendered safely."
  [[ "$bridge_password" =~ ^[A-Za-z0-9_-]+$ ]] ||
    die "SPARK_BRIDGE_PASSWORD contains characters that cannot be rendered safely."
  [[ "$publish_subject" =~ ^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*\.\>$ ]] ||
    die "SPARK_AGENT_PUBLISH_SUBJECT is not a safe NATS prefix ending in '.>'."

  # Concrete values must be NATS string literals. In particular, an unquoted
  # generated hex credential that starts with a digit is parsed as a malformed
  # number. The safe-character checks above make adding the quotes unambiguous.
  rendered_agent_password="\"$agent_password\""
  rendered_bridge_password="\"$bridge_password\""
  rendered_publish_subject="\"$publish_subject\""

  # awk gsub treats the search as a regex; use a literal-marker approach with
  # index()+substr instead.
  substitute() { # substitute SEARCH REPLACE  (reads stdin, writes stdout)
    local search=$1 replace=$2
    AWK_SEARCH="$search" AWK_REPLACE="$replace" awk '
      {
        search = ENVIRON["AWK_SEARCH"]
        replace = ENVIRON["AWK_REPLACE"]
        n = length(search)
        out = ""
        line = $0
        while ((i = index(line, search)) > 0) {
          out = out substr(line, 1, i-1) replace
          line = substr(line, i + n)
        }
        print out line
      }
    '
  }
  export -f substitute 2>/dev/null || true

  {
    substitute "$M_AGENT_PASSWORD" "$rendered_agent_password"
  } <"$NATS_CONF_TEMPLATE" | {
    substitute "$M_BRIDGE_PASSWORD" "$rendered_bridge_password"
  } | {
    substitute "$M_PUBLISH_SUBJECT" "$rendered_publish_subject"
  } >"$RENDERED_CONF"

  chmod 0600 "$RENDERED_CONF"
  # Scrub the secret values from this shell immediately after rendering.
  agent_password=""; bridge_password=""
  rendered_agent_password=""; rendered_bridge_password=""
}

# ---- container takeover safety ----------------------------------------------
takeover_container() {
  if ! docker inspect "$CONTAINER_NAME" >/dev/null 2>&1; then
    return 0
  fi
  # Only remove a stale container that THIS launcher manages: it must carry the
  # ownership label AND run the pinned image. An unrelated NATS container using
  # the same image (but without our label) is left untouched.
  local label existing_image pinned_imageid existing_imageid
  label=$(docker inspect "$CONTAINER_NAME" --format '{{index .Config.Labels "spark-signals.managed"}}' 2>/dev/null || true)
  existing_image=$(docker inspect "$CONTAINER_NAME" --format '{{.Config.Image}}' 2>/dev/null || true)
  existing_imageid=$(docker inspect "$CONTAINER_NAME" --format '{{.Image}}' 2>/dev/null || true)
  pinned_imageid=$(docker image inspect "$NATS_IMAGE" --format '{{.Id}}' 2>/dev/null || true)
  if [ "$label" = "true" ] && [ "$existing_imageid" = "$pinned_imageid" ] && [ -n "$pinned_imageid" ]; then
    log "removing stale managed $CONTAINER_NAME (same pinned image)"
    docker rm --force "$CONTAINER_NAME" >/dev/null
    return 0
  fi
  die "refusing to take over existing container '$CONTAINER_NAME' (image: ${existing_image:-unknown}, managed-label: ${label:-none}); it is not a Spark Signals-managed broker using the pinned image. Remove or rename it manually before starting the service."
}

# ---- image availability -----------------------------------------------------
require_image_present() {
  if ! docker image inspect "$NATS_IMAGE" >/dev/null 2>&1; then
    die "pinned NATS image is not present locally: $NATS_IMAGE. Install it via the documented image procedure; this launcher never pulls."
  fi
}

# ---- main -------------------------------------------------------------------

validate_config
render_config
require_image_present
takeover_container

# Mount the RENDERED config read-only. No --env-file and no -e for secrets: the
# secrets live only inside the root-only rendered file, never in the container
# environment or argv. Bind the client port to loopback only.
# The host-side --publish binds 127.0.0.1 only, so the broker is loopback-
# reachable from the host and not exposed to other hosts. Inside the container,
# NATS must listen on 0.0.0.0 so docker's published-port forward reaches it
# (a container-loopback bind would reject the forward). The CLI flags override
# the config's listen address; the host-side loopback publish is the real
# network boundary.
# Run without exec so this shell remains and the EXIT trap fires to
# remove the rendered credential file when the container exits. systemd
# treats this launcher as MAINPID (Type=simple); ExecStop/docker stop still
# stops the named container.
docker run --rm \
  --name "$CONTAINER_NAME" \
  --label "$MANAGED_LABEL" \
  --publish "127.0.0.1:${HOST_PORT}:4222" \
  --volume "$RENDERED_CONF:/etc/nats/nats-server.conf:ro" \
  "$NATS_IMAGE" \
  --config /etc/nats/nats-server.conf \
  --addr 0.0.0.0 --port 4222
rc=$?
# The EXIT trap removes $RUN_DIR (the rendered credential file). Propagate
# the container exit code so systemd sees the real status.
exit "$rc"
