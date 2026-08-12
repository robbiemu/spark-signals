# Changelog

All notable changes to Spark Signals are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Spark Signals describes its compatibility surface at the deployment boundary
(installed paths, service names, credential files, and the signal schema), not
at a public library API. A minor release adds installation capability in a
backwards-compatible way; operators of a prior install are not forced to change
existing credentials or paths to upgrade.

## [Unreleased]

### Fixed
- Expected LLM identities are now validated through `/v1/models` when
  `served_model_id` is configured. Model readiness emits one
  `MODEL_STATE_CHANGED` event for the initial state and each later transition,
  while the earlier systemd active event remains a loading signal.
- Routine `BASELINE_INITIALIZING` observations no longer become OTEL warning
  logs, and generic LLM-unavailable logs are suppressed in favor of the
  explicit model state transition.
- An initially inactive configured systemd service now emits one down event
  instead of silently establishing an inactive baseline.
- Filesystem read-only health now uses PID 1's host mount table, preventing
  `ProtectSystem=strict` from being misreported as a host filesystem failure.

## [0.2.0] — 2026-07-26

### Added (post-review hardening)
- Installer options `--bin-root`, `--state-root`, and `--no-system-users`
  redirect every filesystem destination and skip host account mutation,
  enabling fully isolated installation testing. The integration suite uses
  these to redirect binaries, units, lib, state, and config away from the
  live `/usr/local/bin` and `/etc/systemd/system`, and asserts the live
  binaries remain unchanged after every run.
- `deploy/tests/rot-reload-broker.sh` performs a real ephemeral broker
  reload during the rotation success-path test (the stubbed `systemctl
  restart` delegates to it), so new-credential acceptance is genuinely
  verified against a running broker.
- ACL, reconnect, and publication integration checks now use a minimal Core
  NATS wire client that reads credentials from protected environment files.
  Credential values are no longer exposed in command arguments.
- Rotation fault-injection tests now fail between the broker and client file
  rewrites for both credential scopes and verify byte-for-byte rollback with no
  temporary files left behind.

### Added
- **NATS Core is now a first-class installed systemd service.** A new
  `spark-signals-nats.service` unit runs the broker through a fixed-purpose
  launcher at `/usr/local/lib/spark-signals/nats-run.sh`. The launcher validates
  `/etc/spark-signals` state, refuses unsafe ownership, permissions, symlinks,
  missing files, or partial credentials, and starts a stable container named
  `spark-signals-nats` bound to loopback only.
- **Immutable, digest-pinned NATS image.** The broker image is referenced by its
  exact repo digest
  (`nats@sha256:c11af972c99ae542de8925e6a7d9c533aa1eb039660420d2074beed6089b3bf0`)
  rather than the floating `nats:2-alpine` tag. The launcher refuses a floating
  tag.
- **Production credentials live exclusively under `/etc/spark-signals`.**
  `nats.env` (root-owned, mode `0600`), `agent.env` (root:spark-signals-agent,
  `0640`), and `bridge.env` (root:spark-signals-bridge, `0640`) are the only
  production credential sources.
- **Safe credential initialization.**
  `install-system.sh --initialize-credentials` creates a fresh, complete
  credential set directly under `/etc/spark-signals` using a CSPRNG, writes
  atomically with explicit ownership and permissions, never prints values, and
  refuses to overwrite an existing complete set.
- **Root-only credential rotation helper.**
  `/usr/local/lib/spark-signals/rotate-nats-credentials.sh` rotates `agent`,
  `bridge`, or `all` credentials entirely on installed state: it generates new
  credentials without printing them, updates NATS and the affected clients
  atomically, restarts the broker and only the affected clients, verifies the
  new credentials are accepted and the previous ones rejected, verifies ACL
  boundaries, and rolls back configuration and services automatically if any
  check fails.
- **Client/broker systemd relationships.** `spark-agent.service` and
  `spark-otel-bridge.service` now declare `Wants=spark-signals-nats.service` and
  `After=spark-signals-nats.service`, so a client start pulls in the broker and
  orders correctly without forcing a client outage on a deliberate broker
  restart (NATS application-level reconnect remains the primary mechanism).
- **Non-secret example templates** for `nats.env`, `agent.env`, and
  `bridge.env` under `deploy/example-config/` for documentation and tests.
- **Isolated development/test tooling.** `deploy/tests/devenv.sh` creates an
  ephemeral dev broker; `deploy/tests/reconnect-dev.sh` tests reconnect against
  ephemeral containers; `deploy/tests/run-tests.sh` runs static and integration
  checks (shell syntax, shellcheck, systemd validation, installer refusals,
  image-digest pinning, ACLs, rotation rollback, and a secret-pattern scan).
- **Operator documentation:** `docs/operations.md` (installed layout, lifecycle,
  credential initialization/rotation, image-digest updates, recovery,
  uninstallation) and `docs/migration-compose-to-systemd.md` (reversible
  migration from the Compose deployment, with exact rollback).

### Fixed
- **NATS authorization is now enforced.** The checked-in `nats-server.conf`
  previously used the legacy bare `publish:`/`subscribe:` permission syntax,
  which NATS 2.10+ does not enforce (an empty `subscribe: []` does not deny all
  subscribes). The configuration now uses explicit `allow`/`deny` permission
  maps so the agent is genuinely publish-only to its site/node subject and the
  bridge is genuinely subscribe-only to `spark.v1.>`. This was verified against
  an ephemeral broker in `deploy/tests/acl-check.sh`. Operators migrating from
  the prior Compose deployment inherit this fix as part of adopting the
  checked-in `nats-server.conf` under `/etc/spark-signals`.

- **Hardened validation and lifecycle.** The launcher and rotation helper now
  require *exact* file modes (numeric ordering is unsafe: `0404` < `0600` but is
  world-readable); the rotation helper rewrites credential files atomically on
  the destination filesystem (same-directory temp + rename, not a cross-device
  `mv`); the launcher no longer `exec`s `docker run`, so its EXIT trap reliably
  removes the rendered credential file from `/run`; and the container takeover
  check only removes a container carrying the `spark-signals.managed=true` label
  running the pinned image.
- **Explicit credential reset.** `--reset-credentials` rebuilds the complete set
  *only* over partial state and refuses a complete set; the environment-variable
  recovery bypass was removed.
- **Installer refuses unsafe installed state.** A symlinked, mis-owned, or
  mis-moded operator secret file now fails the install rather than warning.
  Partial credential state is rejected during preflight, before any program,
  helper, or unit is installed.
- **Installer validates credential semantics before installation.** A legacy
  three-file set that omits the agent publish subject, mismatched broker/client
  passwords, invalid usernames, or an explicit agent identity that disagrees
  with the broker ACL is rejected before program artifacts change. Migration
  guidance now derives identity from the live agent instead of assuming new
  defaults and documents systemd start-limit recovery.
- **Test isolation.** The installer gained `--bin-root`, `--state-root`, and
  `--no-system-users` options so integration tests redirect every destination
  and never touch `/usr/local/bin`, `/var/lib`, or host accounts; guarded test
  paths fail if account-management commands are invoked. The rotation
  integration test now exercises successful `agent`/`bridge`/`all` rotations
  against an ephemeral broker (new accepted, old rejected, publish ACL) in
  addition to forced-failure rollback paths.
- **Rotation-test broker handoff.** Ephemeral broker tests choose an available
  loopback port and wait for Docker to release it before every rebind. Failed
  launches are removed and retried, preventing a teardown race between
  successive rotation scopes.
- **Rendered NATS credentials are quoted string literals.** Digit-leading
  generated hex credentials were intermittently parsed as malformed numeric
  tokens when written into the concrete broker configuration. Production and
  test renderers now quote validated values, with a forced digit-leading ACL
  regression case.
- **Rotation rollback begins before the first credential mutation.** Any
  failure between the broker and client rewrites now restores the complete
  credential set and restarts the prior service state.

### Changed
- **`deploy/install-system.sh` refactored** to the durable-install pattern:
  programs and fixed-purpose helpers install under `/usr/local`, systemd units
  under `/etc/systemd/system`, and operator-managed configuration and
  credentials under `/etc/spark-signals`. A normal install or `--replace`
  **never** overwrites `nats.env`, `agent.env`, `bridge.env`, or the
  deployment-specific `agent.toml`. `--replace` updates only repository-owned
  artifacts (binaries, helpers, units, the tracked `nats-server.conf`, and the
  hardware-capability/signal-policy defaults).
- **The installer no longer auto-starts or restarts production services** during
  a regular file installation. Enable/start must be explicit
  (`--enable-services` enables but does not start; starting is a separate
  reviewed operator step). The legacy user-service migration remains opt-in via
  the second positional argument.
- **Docker Compose is now development/test-only.** `deploy/nats/compose.yml`
  uses a distinct container name (`spark-signals-nats-dev`) and a distinct
  loopback port (`14222`), and is documented as non-production. Production
  scripts never source `deploy/runtime`.
- **`deploy/test-reconnect.sh` restructured** to target the installed
  `spark-signals-nats.service` deliberately; a separate isolated
  `deploy/tests/reconnect-dev.sh` covers the non-production path.
- **`deploy/test-otel.sh`** no longer reads `deploy/runtime`; it sources the
  installed bridge environment (`/etc/spark-signals/bridge.env`, via sudo) or an
  explicit `BRIDGE_ENV` path.
- Documentation (`README.md`, `docs/security-model.md`, `docs/nats-credentials.md`,
  `docs/user-guide.md`, `docs/maple-integration.md`) updated to reflect the
  installed layout and to remove guidance that treated ignored
  `deploy/runtime` files as production state.

### Removed
- **`deploy/rotate-nats-bridge-password.sh`** removed. It was the
  checkout-dependent, single-credential rotation flow; it is fully superseded by
  the installed `/usr/local/lib/spark-signals/rotate-nats-credentials.sh`, which
  rotates both credentials on installed state only.
- **Production no longer depends on `deploy/runtime`**, a Git checkout in a
  particular location, a Compose file mounted from a developer tree, floating
  image tags, or a mixture of checkout state and installed `/etc` state.

### Migration considerations
Operators of the prior Compose-based deployment must migrate to the installed
service. The migration snapshots the actual live credential sources and
assembles a complete `/etc/spark-signals` set before installation, so installer
preflight cannot leave a partial cutover. Both currently deployed credentials
should be rotated during the migration. The exact, reversible procedure
(including pre-flight, credential initialization, broker cutover, validation,
and rollback) is in
`docs/migration-compose-to-systemd.md`. No credential values appear in that
document. Do not perform the migration until you have reviewed it.

## [0.1.0]
- Initial prototype: host-native telemetry agent, NATS Core publishing, OTLP
  bridge, Compose-based NATS broker, and the original system installer.
