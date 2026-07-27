# Security model

The agent runs as an unprivileged systemd service, opens no listening socket,
and reads ordinary local kernel and NVIDIA interfaces. It publishes only to its
own node subject. The OTEL bridge has the inverse NATS permission: subscribe to
Spark Signals and publish nothing.

Production credentials live exclusively under `/etc/spark-signals` as
root-owned files: `nats.env` is mode `0600`, while `agent.env` and `bridge.env`
are mode `0640` and readable only by the corresponding service group. They are
created by `install-system.sh --initialize-credentials` (a CSPRNG-generated,
atomic, never-printed write) and rotated by the installed root-only helper
`/usr/local/lib/spark-signals/rotate-nats-credentials.sh`. The legacy ignored
`deploy/runtime/` directory is development/test staging only; production
scripts never source it. Secrets must not be placed in command-line arguments,
TOML, systemd units, the container's inspect-visible environment, logs,
signals, or commits. TLS CA and credential files are supported for NATS and
LLM probes.

The example broker binds to loopback. Exposing NATS to another host requires TLS
and a deliberate firewall change. Username/password ACLs are suitable for the
single-host prototype; per-node NKeys or operator JWTs are the production
upgrade when several hosts share a broker.

Production uses separate `spark-signals-agent` and `spark-signals-bridge`
system accounts and units under `multi-user.target`. It has no runtime
dependency on the SSH/installing user and needs no systemd lingering. The
development user units are retained only for unprivileged iteration.

The Maple target plugin does not accept authorization from an environment file.
It opens the producer credential with `O_NOFOLLOW`, requires
a regular root-owned mode-`0600` file under a root-controlled directory chain,
limits its size, and validates its configured schema, producer, endpoint, protocol,
and username shape. It constructs the Basic header in memory, then permanently
drops root and supplementary groups before initializing OTEL or NATS. The
credential contents, password, and header are never placed in argv, the environment,
logs, or telemetry.

If a NATS password is exposed, the installed root-only helper
`/usr/local/lib/spark-signals/rotate-nats-credentials.sh` rotates the `agent`,
`bridge`, or `all` credentials entirely on installed state under
`/etc/spark-signals`. It generates new credentials with a CSPRNG without
printing them, updates NATS and the affected clients atomically, restarts the
broker and only the affected clients, proves the new credential succeeds while
the old is rejected, verifies the authorization boundaries, and rolls back
configuration and services if any check fails. Temporary backups live only
under a root-only ephemeral directory in `/run` and are removed on every exit
path. See [operations](operations.md#credential-rotation).

The rotation script runs as root, refuses shell tracing, and changes
credentials and live services.

> [!IMPORTANT]
> Review scripts before running them with root privileges.

Model probes collect only endpoint availability and numeric operational
metrics. The agent does not collect prompts, responses, model paths, API keys,
process command lines, or unconstrained Prometheus labels.
