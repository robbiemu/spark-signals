#!/usr/bin/env bash
# shellcheck disable=SC2317,SC2015,SC2016 # test runner: helpers invoked indirectly; intentional if/&& patterns and literal $-strings
# run-tests.sh — static and isolated test runner for the Spark Signals
# production-installation layout.
#
# These tests NEVER touch /etc/spark-signals, the live spark-signals-nats
# service, or production credentials. They run shell syntax checks, systemd unit
# validation, installer/refusal behavior (in isolated temp roots), launcher
# path/digest invariants, NATS authorization syntax, ACL checks (against an
# ephemeral container when Docker is available), and a secret-pattern scan of
# tracked and currently-untracked implementation files.
#
# Tests that require root, systemd, or Docker are gated behind
# SPARK_SIGNALS_INTEGRATION=1 and are skipped (with a clear reason) otherwise.
#
# Usage: run-tests.sh
#        SPARK_SIGNALS_INTEGRATION=1 run-tests.sh   (enables root/docker tests)
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo_root=$(cd -- "$script_dir/../.." && pwd)
ts_dir="$script_dir"

PASSES=0
FAILURES=0
SKIPPED=0
FAIL_MESSAGES=()

# Record both live binary hashes before any integration test. A size-only check
# can miss a nonzero overwrite; the post-suite gate requires byte-for-byte
# identity for every live binary that existed at suite start.
LIVE_AGENT=/usr/local/bin/spark-agent
LIVE_BRIDGE=/usr/local/bin/spark-otel-bridge
LIVE_AGENT_HASH_BEFORE=""
LIVE_BRIDGE_HASH_BEFORE=""
[ -f "$LIVE_AGENT" ] && LIVE_AGENT_HASH_BEFORE=$(sha256sum "$LIVE_AGENT" | awk '{print $1}')
[ -f "$LIVE_BRIDGE" ] && LIVE_BRIDGE_HASH_BEFORE=$(sha256sum "$LIVE_BRIDGE" | awk '{print $1}')

# Every isolated installer invocation gets a PATH guard that fails immediately
# if the installer attempts to mutate host accounts. This makes
# --no-system-users structural rather than dependent on accounts already
# existing on the test host.
account_guard_dir=$(mktemp -d /tmp/spark-account-guard.XXXXXX)
cleanup_runner() { rm -rf -- "$account_guard_dir"; }
trap cleanup_runner EXIT
for account_cmd in groupadd useradd usermod; do
  printf '#!/usr/bin/env bash\nprintf "unexpected host-account mutation: %%s\\n" "$0" >&2\nexit 97\n' \
    >"$account_guard_dir/$account_cmd"
  chmod +x "$account_guard_dir/$account_cmd"
done

enter() { printf '\n=== %s ===\n' "$1"; }
pass()  { printf '  PASS: %s\n' "$1"; PASSES=$((PASSES+1)); }
skip()  { printf '  SKIP: %s\n' "$1"; SKIPPED=$((SKIPPED+1)); }
fail()  { printf '  FAIL: %s\n' "$1" >&2; FAILURES=$((FAILURES+1)); FAIL_MESSAGES+=("$1"); }

# Assert helper: assert_eq NAME EXPECTED ACTUAL
assert_eq() {  # shellcheck disable=SC2317 # invoked throughout
  local name=$1 expected=$2 actual=$3
  if [ "$expected" = "$actual" ]; then pass "$name"; else fail "$name (expected [$expected] got [$actual])"; fi
}
assert_contains() { # assert_contains NAME HAYSTACK NEEDLE  # shellcheck disable=SC2317
  local name=$1 haystack=$2 needle=$3
  if printf '%s' "$haystack" | grep -qF "$needle"; then pass "$name"; else fail "$name (missing [$needle])"; fi
}

# =========================================================================
enter "shell syntax (bash -n)"

for f in \
  "$repo_root/deploy/install-system.sh" \
  "$repo_root/deploy/lib/nats-run.sh" \
  "$repo_root/deploy/lib/rotate-nats-credentials.sh" \
  "$repo_root/deploy/test-reconnect.sh" \
  "$repo_root/deploy/test-nats.sh" \
  "$repo_root/deploy/test-otel.sh" \
  "$repo_root/deploy/tests/devenv.sh" \
  "$repo_root/deploy/tests/reconnect-dev.sh" \
  "$repo_root/deploy/tests/acl-check.sh" \
  "$repo_root/deploy/tests/rotation-check.sh" \
  "$repo_root/deploy/tests/rot-reload-broker.sh" \
  "$repo_root/deploy/tests/run-tests.sh"; do
  if bash -n "$f" 2>/dev/null; then pass "bash -n $(basename "$f")"; else fail "bash -n $(basename "$f")"; fi
done

# Parse Python test helpers without creating __pycache__ in the checkout.
if python3 -c 'import ast, pathlib, sys; ast.parse(pathlib.Path(sys.argv[1]).read_text())' \
  "$repo_root/deploy/tests/nats-wire-client.py"; then
  pass "python syntax nats-wire-client.py"
else
  fail "python syntax nats-wire-client.py"
fi

# =========================================================================
enter "shellcheck (when available)"

if command -v shellcheck >/dev/null 2>&1; then
  for f in \
    "$repo_root/deploy/install-system.sh" \
    "$repo_root/deploy/lib/nats-run.sh" \
    "$repo_root/deploy/lib/rotate-nats-credentials.sh" \
    "$repo_root/deploy/test-reconnect.sh" \
    "$repo_root/deploy/test-nats.sh" \
    "$repo_root/deploy/test-otel.sh" \
    "$repo_root/deploy/tests/devenv.sh" \
    "$repo_root/deploy/tests/reconnect-dev.sh" \
    "$repo_root/deploy/tests/acl-check.sh" \
    "$repo_root/deploy/tests/rotation-check.sh" \
    "$repo_root/deploy/tests/rot-reload-broker.sh" \
    "$repo_root/deploy/tests/run-tests.sh"; do
    # SC2317 (unreachable via trap) and SC1090 (non-constant source) are
    # acknowledged patterns; everything else must be clean.
    if shellcheck -x "$f" 2>&1 | grep -v 'SC2317\|SC1090' | grep -q .; then
      fail "shellcheck $(basename "$f")"
    else
      pass "shellcheck $(basename "$f")"
    fi
  done
else
  skip "shellcheck (not installed)"
fi

# =========================================================================
enter "systemd unit static validation"

if command -v systemd-analyze >/dev/null 2>&1; then
  units=(spark-signals-nats.service spark-agent.service spark-otel-bridge.service)
  # Verify against a minimal root containing only our units. systemd-analyze
  # needs the helpers/ExecStart to exist; we point it at the repo tree.
  out=$(systemd-analyze verify \
    "$repo_root/deploy/systemd/spark-signals-nats.service" \
    "$repo_root/deploy/systemd/spark-agent.service" \
    "$repo_root/deploy/systemd/spark-otel-bridge.service" 2>&1 || true)
  # Ignore expected "not executable"/"no such file" for not-yet-installed paths
  # and unrelated pre-existing units on the host.
  filtered=$(printf '%s\n' "$out" | grep -v 'not executable\|No such file\|dgx-\|Permission denied' || true)
  if [ -z "$filtered" ]; then pass "systemd-analyze verify (3 units)"; else fail "systemd-analyze verify"; printf '%s\n' "$filtered" >&2; fi

  # Each unit must be a [Install]/WantedBy=multi-user.target system service.
  for u in "${units[@]}"; do
    assert_contains "$u has WantedBy=multi-user.target" \
      "$(cat "$repo_root/deploy/systemd/$u")" "WantedBy=multi-user.target"
  done
else
  skip "systemd-analyze (not available)"
fi

# =========================================================================
enter "installed production paths use only /etc and /usr/local"

for u in spark-signals-nats.service spark-agent.service spark-otel-bridge.service; do
  content=$(cat "$repo_root/deploy/systemd/$u")
  # No home-directory or checkout-relative paths in production units.
  if printf '%s' "$content" | grep -Eq '/home/|/users/|/Users/|/root/'; then
    fail "$u references a home/checkout path"
  else
    pass "$u uses no home/checkout paths"
  fi
  # ExecStart must reference /usr/local or /etc only (not a repo path).
  execstart=$(printf '%s\n' "$content" | grep -E '^ExecStart=' | head -1)
  if printf '%s' "$execstart" | grep -Eq '/usr/local/|/etc/'; then
    pass "$u ExecStart under /usr/local or /etc"
  else
    fail "$u ExecStart not under /usr/local or /etc ($execstart)"
  fi
done

# Launcher uses only /etc and /usr/local by default.
launcher=$(cat "$repo_root/deploy/lib/nats-run.sh")
if printf '%s' "$launcher" | grep -Eq '/home/|deploy/runtime|deploy/nats'; then
  fail "nats-run.sh references checkout/home paths"
else
  pass "nats-run.sh uses only /etc and /usr/local"
fi

# =========================================================================
enter "NATS image digest pinning"

digest="sha256:c11af972c99ae542de8925e6a7d9c533aa1eb039660420d2074beed6089b3bf0"
assert_contains "nats-run.sh pins exact digest" "$launcher" "nats@$digest"
# Must NOT use a floating tag like nats:2-alpine in the launcher.
if printf '%s' "$launcher" | grep -Eq 'nats:2-alpine|nats:[0-9]+\s'; then
  fail "nats-run.sh uses a floating image tag"
else
  pass "nats-run.sh refuses floating tag (digest-pinned)"
fi

# =========================================================================
enter "compose is dev/test-only and isolated from production"

compose=$(cat "$repo_root/deploy/nats/compose.yml")
assert_contains "compose declares dev/test-only" "$compose" "DEVELOPMENT / TEST ONLY"
assert_contains "compose uses distinct container name" "$compose" "spark-signals-nats-dev"
assert_contains "compose uses distinct port" "$compose" "127.0.0.1:14222:4222"
# Must not reference the production name.
if printf '%s' "$compose" | grep -q 'spark-signals-nats:'; then
  fail "compose references production container name"
else
  pass "compose does not reference production container name"
fi
# Must not MOUNT or SOURCE /etc/spark-signals (prose mentions are fine; the
# invariant is that no volume/env_file/source line points at production state).
compose_active=$(printf '%s\n' "$compose" | grep -E 'volume|env_file|source|:/etc|/etc/spark-signals:' || true)
if printf '%s' "$compose_active" | grep -q '/etc/spark-signals'; then
  fail "compose mounts/sources production /etc state"
else
  pass "compose does not mount/source production /etc state"
fi

# =========================================================================
enter "NATS authorization configuration syntax"

nats_conf=$(cat "$repo_root/deploy/nats/nats-server.conf")
assert_contains "nats-server.conf binds loopback" "$nats_conf" "listen: 127.0.0.1:4222"
assert_contains "agent allowed to publish its subject" "$nats_conf" 'allow: $SPARK_AGENT_PUBLISH_SUBJECT'
assert_contains "agent publish denied elsewhere" "$nats_conf" 'deny: ">"'
assert_contains "bridge subscribes spark.v1.>" "$nats_conf" 'allow: "spark.v1.>"'
# Agent must not subscribe; bridge must not publish. Both express this as
# deny: ">" in the relevant permission block.
agent_block=$(printf '%s\n' "$nats_conf" | sed -n '/user: spark-agent/,/user: spark-bridge/p')
if printf '%s\n' "$agent_block" | grep -A3 'subscribe:' | grep -q 'deny: ">"'; then
  pass "agent subscribe denied (publish-only)"
else
  fail "agent subscribe not denied"
fi
bridge_block=$(printf '%s\n' "$nats_conf" | sed -n '/user: spark-bridge/,$p')
if printf '%s\n' "$bridge_block" | grep -A3 'publish:' | grep -q 'deny: ">"'; then
  pass "bridge publish denied (subscribe-only)"
else
  fail "bridge publish not denied"
fi

# =========================================================================
# =========================================================================
enter "installer refusal: non-root"

if [ "$(id -u)" -eq 0 ]; then
  tmp=$(mktemp -d /tmp/spark-test.XXXXXX)
  if command -v setpriv >/dev/null 2>&1 && id nobody >/dev/null 2>&1; then
    nobody_uid=$(id -u nobody)
    nobody_gid=$(id -g nobody)
    if setpriv --reuid "$nobody_uid" --regid "$nobody_gid" --clear-groups \
      "$repo_root/deploy/install-system.sh" "$repo_root" \
      --config-root "$tmp/cfg" --lib-root "$tmp/lib" --unit-root "$tmp/units" \
      --bin-root "$tmp/bin" --state-root "$tmp/state" --no-system-users \
      >/dev/null 2>&1; then
      fail "installer ran after privileges were dropped to nobody"
    else
      pass "installer refuses non-root (setpriv)"
    fi
  else
    skip "installer non-root refusal (setpriv or nobody unavailable)"
  fi
  rm -rf -- "$tmp"
else
  tmp=$(mktemp -d /tmp/spark-test.XXXXXX)
  if "$repo_root/deploy/install-system.sh" "$repo_root" --config-root "$tmp/cfg" >/dev/null 2>&1; then
    fail "installer ran as non-root"
  else
    pass "installer refuses non-root"
  fi
  rm -rf -- "$tmp"
fi

# =========================================================================
# Isolated installer harness: every destination redirected to a temp tree and
# --no-system-users prevents host account mutation. These run only under
# SPARK_SIGNALS_INTEGRATION=1 as root.
run_isolated_install() { # run_isolated_install REPO ARGS...
  local rroot=$1; shift
  PATH="$account_guard_dir:$PATH" "$repo_root/deploy/install-system.sh" "$rroot" "$@"
}

fresh_install_root() { # echoes a fresh temp dir path
  mktemp -d /tmp/spark-test.XXXXXX
}

# =========================================================================
enter "installer: --initialize-credentials (creation, refusal, reset semantics)"

if [ "$(id -u)" -eq 0 ] && [ "${SPARK_SIGNALS_INTEGRATION:-0}" = 1 ]; then
  root=$(fresh_install_root); cfg="$root/cfg"
  log1="$root/init1.log"
  if SPARK_AGENT_PUBLISH_SUBJECT="spark.v1.test.node1.>" \
     run_isolated_install "$repo_root" --initialize-credentials --config-root "$cfg" --no-system-users >"$log1" 2>&1; then
    pass "initialize-credentials creates a complete set"
  else
    fail "initialize-credentials failed on empty state"; cat "$log1" >&2
  fi
  if [ -f "$cfg/nats.env" ] && [ -f "$cfg/agent.env" ] && [ -f "$cfg/bridge.env" ]; then
    pass "all three env files created"
  else
    fail "env files missing"
  fi
  if [ "$(stat -c '%a' "$cfg/nats.env")" = "600" ]; then
    pass "nats.env mode 0600"
  else
    fail "nats.env mode"
  fi
  if [ "$(stat -c '%a' "$cfg/agent.env")" = "640" ]; then
    pass "agent.env mode 0640"
  else
    fail "agent.env mode"
  fi
  if [ "$(stat -c '%a' "$cfg/bridge.env")" = "640" ]; then
    pass "bridge.env mode 0640"
  else
    fail "bridge.env mode"
  fi
  if [ "$(stat -c '%U' "$cfg/nats.env")" = "root" ]; then
    pass "nats.env root-owned"
  else
    fail "nats.env owner"
  fi

  # Refuses to overwrite a COMPLETE set.
  log2="$root/init2.log"
  if SPARK_AGENT_PUBLISH_SUBJECT="spark.v1.test.node1.>" \
     run_isolated_install "$repo_root" --initialize-credentials --config-root "$cfg" --no-system-users >"$log2" 2>&1; then
    fail "initialize-credentials overwrote a complete set"
  else
    pass "initialize-credentials refuses a complete set"
  fi

  # --reset-credentials also refuses a complete set.
  log2b="$root/init2b.log"
  if SPARK_AGENT_PUBLISH_SUBJECT="spark.v1.test.node1.>" \
     run_isolated_install "$repo_root" --reset-credentials --config-root "$cfg" --no-system-users >"$log2b" 2>&1; then
    fail "--reset-credentials overwrote a complete set"
  else
    pass "--reset-credentials refuses a complete set"
  fi

  # Requires SPARK_AGENT_PUBLISH_SUBJECT.
  log3="$root/init3.log"; cfg2="$root/cfg2"
  if run_isolated_install "$repo_root" --initialize-credentials --config-root "$cfg2" --no-system-users >"$log3" 2>&1; then
    fail "initialize-credentials ran without SPARK_AGENT_PUBLISH_SUBJECT"
  else
    pass "initialize-credentials requires SPARK_AGENT_PUBLISH_SUBJECT"
  fi

  # --reset-credentials rebuilds over PARTIAL state (remove one file).
  rm -f "$cfg/bridge.env"
  log4="$root/init4.log"
  if SPARK_AGENT_PUBLISH_SUBJECT="spark.v1.test.node1.>" \
     run_isolated_install "$repo_root" --reset-credentials --config-root "$cfg" --no-system-users >"$log4" 2>&1; then
    pass "--reset-credentials rebuilds over partial state"
    if [ -f "$cfg/bridge.env" ]; then
      pass "--reset-credentials regenerated bridge.env"
    else
      fail "--reset-credentials did not regenerate bridge.env"
    fi
  else
    fail "--reset-credentials refused partial state"; cat "$log4" >&2
  fi

  # Credential modes reject symlinked destinations even though credential-only
  # dispatch does not enter the normal-install preflight.
  cfg3="$root/cfg3"; mkdir -p "$cfg3"; ln -s /tmp/does-not-exist "$cfg3/nats.env"
  if SPARK_AGENT_PUBLISH_SUBJECT="spark.v1.test.node1.>" \
     run_isolated_install "$repo_root" --initialize-credentials --config-root "$cfg3" --no-system-users \
       >"$root/init-symlink.log" 2>&1; then
    fail "initialize-credentials accepted a symlinked destination"
  else
    pass "initialize-credentials refuses symlinked destinations"
  fi

  rm -rf -- "$root"
else
  skip "initialize-credentials (needs root + SPARK_SIGNALS_INTEGRATION=1)"
fi

# =========================================================================
enter "installer: refusal of unsafe installed state (symlink / owner / mode)"

if [ "$(id -u)" -eq 0 ] && [ "${SPARK_SIGNALS_INTEGRATION:-0}" = 1 ]; then
  root=$(fresh_install_root); cfg="$root/cfg"; lib="$root/lib"; unit_root="$root/units"; bin="$root/bin"; state="$root/state"
  # Build a fake repo tree.
  fakerepo="$root/repo"; mkdir -p "$fakerepo/target/release" "$fakerepo/deploy/lib" "$fakerepo/deploy/systemd" "$fakerepo/deploy/nats" "$fakerepo/deploy/example-config" "$fakerepo/deploy/hardware-capabilities" "$fakerepo/deploy/signal-policies"
  cp "$repo_root/deploy/lib/"*.sh "$fakerepo/deploy/lib/"
  cp "$repo_root/deploy/systemd/"*.service "$fakerepo/deploy/systemd/"
  cp "$repo_root/deploy/nats/nats-server.conf" "$fakerepo/deploy/nats/"
  cp "$repo_root/deploy/example-config/agent.toml" "$fakerepo/deploy/example-config/"
  cp "$repo_root/deploy/hardware-capabilities/"*.toml "$fakerepo/deploy/hardware-capabilities/"
  cp "$repo_root/deploy/signal-policies/"*.toml "$fakerepo/deploy/signal-policies/"
  : >"$fakerepo/target/release/spark-agent"
  : >"$fakerepo/target/release/spark-otel-bridge"

  # Seed an UNSAFE installed state: a symlinked nats.env.
  mkdir -p "$cfg"; ln -s /tmp/nonexistent-target "$cfg/nats.env"
  logS="$root/symlink.log"
  if run_isolated_install "$fakerepo" --replace --config-root "$cfg" --lib-root "$lib" --unit-root "$unit_root" --bin-root "$bin" --state-root "$state" --no-system-users --no-daemon-reload >"$logS" 2>&1; then
    fail "installer accepted a symlinked nats.env"
  else
    pass "installer refuses symlinked secret file"
  fi

  # Unsafe mode: nats.env world-readable (0644 instead of 0600).
  rm -f "$cfg/nats.env"; printf 'SPARK_AGENT_PASSWORD=x\nSPARK_BRIDGE_PASSWORD=y\nSPARK_AGENT_PUBLISH_SUBJECT=z.>\n' >"$cfg/nats.env"; chmod 644 "$cfg/nats.env"; chown root:root "$cfg/nats.env"
  # Provide valid agent/bridge env so the only problem is nats.env mode.
  printf 'NATS_URL=nats://127.0.0.1:4222\nNATS_USER=spark-agent\nNATS_PASSWORD=a\n' >"$cfg/agent.env"; chmod 640 "$cfg/agent.env"; chown root:root "$cfg/agent.env"
  printf 'NATS_URL=nats://127.0.0.1:4222\nNATS_USER=spark-bridge\nNATS_PASSWORD=b\n' >"$cfg/bridge.env"; chmod 640 "$cfg/bridge.env"; chown root:root "$cfg/bridge.env"
  logM="$root/mode.log"
  if run_isolated_install "$fakerepo" --replace --config-root "$cfg" --lib-root "$lib" --unit-root "$unit_root" --bin-root "$bin" --state-root "$state" --no-system-users --no-daemon-reload >"$logM" 2>&1; then
    fail "installer accepted a world-readable nats.env (mode 0644)"
  else
    pass "installer refuses unsafe mode on secret file"
  fi

  # Partial state must be refused before any PROGRAM target is installed.
  rm -f "$cfg/agent.env" "$cfg/bridge.env"
  chmod 600 "$cfg/nats.env"
  rm -rf "$bin" "$lib" "$unit_root" "$state"
  if run_isolated_install "$fakerepo" --replace --config-root "$cfg" --lib-root "$lib" \
       --unit-root "$unit_root" --bin-root "$bin" --state-root "$state" \
       --no-system-users --no-daemon-reload >"$root/partial.log" 2>&1; then
    fail "installer accepted partial credential state"
  else
    pass "installer refuses partial credential state"
  fi
  if [ -e "$bin/spark-agent" ] || [ -e "$lib/nats-run.sh" ]; then
    fail "installer changed PROGRAM targets before rejecting partial state"
  else
    pass "partial-state refusal occurs before PROGRAM installation"
  fi

  # Three files are not enough: a legacy broker file can omit the publish ACL
  # key. Semantic preflight must reject it before changing PROGRAM targets.
  rm -rf "$bin" "$lib" "$unit_root" "$state"
  printf 'SPARK_AGENT_PASSWORD=a\nSPARK_BRIDGE_PASSWORD=b\n' >"$cfg/nats.env"
  chmod 600 "$cfg/nats.env"; chown root:root "$cfg/nats.env"
  printf 'NATS_URL=nats://127.0.0.1:4222\nNATS_USER=spark-agent\nNATS_PASSWORD=a\n' >"$cfg/agent.env"
  chmod 640 "$cfg/agent.env"; chown root:root "$cfg/agent.env"
  printf 'NATS_URL=nats://127.0.0.1:4222\nNATS_USER=spark-bridge\nNATS_PASSWORD=b\n' >"$cfg/bridge.env"
  chmod 640 "$cfg/bridge.env"; chown root:root "$cfg/bridge.env"
  if run_isolated_install "$fakerepo" --replace --config-root "$cfg" --lib-root "$lib" \
       --unit-root "$unit_root" --bin-root "$bin" --state-root "$state" \
       --no-system-users --no-daemon-reload >"$root/missing-key.log" 2>&1; then
    fail "installer accepted complete files with a missing publish subject"
  else
    pass "installer refuses semantically incomplete credential files"
  fi
  if [ -e "$bin/spark-agent" ] || [ -e "$lib/nats-run.sh" ]; then
    fail "installer changed PROGRAM targets before rejecting missing credential keys"
  else
    pass "missing-key refusal occurs before PROGRAM installation"
  fi

  # Explicit identity and ACL must agree.
  printf 'SPARK_AGENT_PASSWORD=a\nSPARK_BRIDGE_PASSWORD=b\nSPARK_AGENT_PUBLISH_SUBJECT=spark.v1.wrong.node.>\n' >"$cfg/nats.env"
  printf 'NATS_URL=nats://127.0.0.1:4222\nNATS_USER=spark-agent\nNATS_PASSWORD=a\nSPARK_SITE=home\nSPARK_NODE=node1\n' >"$cfg/agent.env"
  chmod 600 "$cfg/nats.env"; chown root:root "$cfg/nats.env"
  chmod 640 "$cfg/agent.env"; chown root:root "$cfg/agent.env"
  if run_isolated_install "$fakerepo" --replace --config-root "$cfg" --lib-root "$lib" \
       --unit-root "$unit_root" --bin-root "$bin" --state-root "$state" \
       --no-system-users --no-daemon-reload >"$root/identity-mismatch.log" 2>&1; then
    fail "installer accepted an agent identity / publish ACL mismatch"
  else
    pass "installer refuses agent identity / publish ACL mismatch"
  fi
  rm -rf -- "$root"
else
  skip "unsafe-state refusal (needs root + SPARK_SIGNALS_INTEGRATION=1)"
fi

# =========================================================================
enter "installer: --replace preserves operator-managed files byte-for-byte"

if [ "$(id -u)" -eq 0 ] && [ "${SPARK_SIGNALS_INTEGRATION:-0}" = 1 ]; then
  root=$(fresh_install_root); cfg="$root/cfg"; lib="$root/lib"; unit_root="$root/units"; bin="$root/bin"; state="$root/state"
  fakerepo="$root/repo"; mkdir -p "$fakerepo/target/release" "$fakerepo/deploy/lib" "$fakerepo/deploy/systemd" "$fakerepo/deploy/nats" "$fakerepo/deploy/example-config" "$fakerepo/deploy/hardware-capabilities" "$fakerepo/deploy/signal-policies"
  cp "$repo_root/deploy/lib/"*.sh "$fakerepo/deploy/lib/"
  cp "$repo_root/deploy/systemd/"*.service "$fakerepo/deploy/systemd/"
  cp "$repo_root/deploy/nats/nats-server.conf" "$fakerepo/deploy/nats/"
  cp "$repo_root/deploy/example-config/agent.toml" "$fakerepo/deploy/example-config/"
  cp "$repo_root/deploy/hardware-capabilities/"*.toml "$fakerepo/deploy/hardware-capabilities/"
  cp "$repo_root/deploy/signal-policies/"*.toml "$fakerepo/deploy/signal-policies/"
  : >"$fakerepo/target/release/spark-agent"
  : >"$fakerepo/target/release/spark-otel-bridge"

  # Seed operator state with valid modes/owners.
  mkdir -p "$cfg"
  printf 'SPARK_AGENT_PASSWORD=secret-a\nSPARK_BRIDGE_PASSWORD=secret-b\nSPARK_AGENT_PUBLISH_SUBJECT=spark.v1.t.n1.>\n' >"$cfg/nats.env"; chmod 600 "$cfg/nats.env"; chown root:root "$cfg/nats.env"
  printf 'NATS_URL=nats://127.0.0.1:4222\nNATS_USER=spark-agent\nNATS_PASSWORD=secret-a\n' >"$cfg/agent.env"; chmod 640 "$cfg/agent.env"; chown root:root "$cfg/agent.env"
  printf 'NATS_URL=nats://127.0.0.1:4222\nNATS_USER=spark-bridge\nNATS_PASSWORD=secret-b\n' >"$cfg/bridge.env"; chmod 640 "$cfg/bridge.env"; chown root:root "$cfg/bridge.env"
  printf 'hardware_capabilities_dir = "%s/hardware-capabilities"\nsignal_policies_dir = "%s/signal-policies"\n' "$cfg" "$cfg" >"$cfg/agent.toml"; chmod 644 "$cfg/agent.toml"; chown root:root "$cfg/agent.toml"

  hn0=$(sha256sum "$cfg/nats.env" | awk '{print $1}')
  ha0=$(sha256sum "$cfg/agent.env" | awk '{print $1}')
  hb0=$(sha256sum "$cfg/bridge.env" | awk '{print $1}')
  ht0=$(sha256sum "$cfg/agent.toml" | awk '{print $1}')

  logR="$root/replace.log"
  if run_isolated_install "$fakerepo" --replace --config-root "$cfg" --lib-root "$lib" --unit-root "$unit_root" --bin-root "$bin" --state-root "$state" --no-system-users --no-daemon-reload >"$logR" 2>&1; then
    pass "--replace install succeeded"
  else
    fail "--replace install failed"; cat "$logR" >&2
  fi
  hn1=$(sha256sum "$cfg/nats.env" | awk '{print $1}')
  ha1=$(sha256sum "$cfg/agent.env" | awk '{print $1}')
  hb1=$(sha256sum "$cfg/bridge.env" | awk '{print $1}')
  ht1=$(sha256sum "$cfg/agent.toml" | awk '{print $1}')
  if [ "$hn0" = "$hn1" ]; then
    pass "nats.env preserved"
  else
    fail "nats.env changed"
  fi
  if [ "$ha0" = "$ha1" ]; then
    pass "agent.env preserved"
  else
    fail "agent.env changed"
  fi
  if [ "$hb0" = "$hb1" ]; then
    pass "bridge.env preserved"
  else
    fail "bridge.env changed"
  fi
  if [ "$ht0" = "$ht1" ]; then
    pass "agent.toml preserved"
  else
    fail "agent.toml changed"
  fi
  # Repository-owned artifacts WERE updated, and into the redirected roots (NOT /usr/local/bin).
  if [ -f "$lib/nats-run.sh" ]; then
    pass "helper installed under redirected lib root"
  else
    fail "helper not in redirected lib root"
  fi
  if [ -f "$bin/spark-agent" ]; then
    pass "binary installed under redirected bin root"
  else
    fail "binary not in redirected bin root"
  fi
  rm -rf -- "$root"
else
  skip "--replace preservation (needs root + SPARK_SIGNALS_INTEGRATION=1)"
fi

# =========================================================================
enter "secret-pattern scan of tracked + new files"

# Scan BOTH tracked files and currently-untracked implementation files (the
# prior version used git ls-files, which missed all new files).
bad=0
scan_paths=$( { git -C "$repo_root" ls-files 'deploy/*' 'docs/*' '*.md'; git -C "$repo_root" ls-files -o --exclude-standard 'deploy/*' 'docs/*' '*.md'; } | grep -vE '\.(toml|lock)$' | sort -u )
while IFS= read -r f; do
  case "$f" in *.example|*.env.test) continue;; esac
  if grep -En '(password|PASSWORD)[[:space:]]*[:=][[:space:]]*[A-Za-z0-9/+]{20,}' "$f" 2>/dev/null \
     | grep -viE 'replace-with|placeholder|fixture|example|<|changeme|\$|environ|awk_|env\[|format|printf|literal|search|digest|sha|generate|csprng|hex 32|rand|sourced|imported|described|declared' | grep -q .; then
    printf '  suspicious secret-like value in %s\n' "$f" >&2
    bad=$((bad+1))
  fi
done <<<"$scan_paths"
if [ "$bad" -eq 0 ]; then pass "no secret-like patterns in tracked + new files"; else fail "secret-like patterns found ($bad)"; fi

# =========================================================================
enter "ACL verification (ephemeral container)"

if [ "${SPARK_SIGNALS_INTEGRATION:-0}" = 1 ] && command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  if "$ts_dir/acl-check.sh" "$repo_root"; then
    pass "ACL checks (agent publish / bridge subscribe / denials)"
  else
    fail "ACL checks"
  fi
else
  skip "ACL verification (needs SPARK_SIGNALS_INTEGRATION=1 + docker)"
fi

# =========================================================================
enter "rotation (success for agent/bridge/all + rollback + cleanup)"

if [ "${SPARK_SIGNALS_INTEGRATION:-0}" = 1 ] && [ "$(id -u)" -eq 0 ] && command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  if "$ts_dir/rotation-check.sh" "$repo_root"; then
    pass "rotation (agent/bridge/all success + rollback + cleanup)"
  else
    fail "rotation checks"
  fi
else
  skip "rotation (needs root + SPARK_SIGNALS_INTEGRATION=1 + docker)"
fi

# =========================================================================
enter "live-host isolation regression guard"

if [ -n "$LIVE_AGENT_HASH_BEFORE" ]; then
  live_agent_after=$(sha256sum "$LIVE_AGENT" | awk '{print $1}')
  assert_eq "live spark-agent binary unchanged byte-for-byte" "$LIVE_AGENT_HASH_BEFORE" "$live_agent_after"
else
  skip "live spark-agent hash guard (binary absent at suite start)"
fi
if [ -n "$LIVE_BRIDGE_HASH_BEFORE" ]; then
  live_bridge_after=$(sha256sum "$LIVE_BRIDGE" | awk '{print $1}')
  assert_eq "live spark-otel-bridge binary unchanged byte-for-byte" "$LIVE_BRIDGE_HASH_BEFORE" "$live_bridge_after"
else
  skip "live spark-otel-bridge hash guard (binary absent at suite start)"
fi


# =========================================================================
enter "summary"
printf '\n  passed:  %d\n  failed:  %d\n  skipped: %d\n' "$PASSES" "$FAILURES" "$SKIPPED"
if [ "$FAILURES" -gt 0 ]; then
  printf '\nFAILURES:\n' >&2
  for m in "${FAIL_MESSAGES[@]}"; do printf '  - %s\n' "$m" >&2; done
  exit 1
fi
exit 0
