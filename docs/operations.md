# Operations guide

This document describes the production installation of Spark Signals: the
installed filesystem layout, ownership and permission requirements, the service
lifecycle, credential initialization and rotation, image-digest updates,
recovery from partial configuration, and uninstallation boundaries.

The production system no longer depends on a Git checkout, ignored runtime
secret staging, a Compose file mounted from a developer tree, or floating
container image tags. Docker may run the NATS process, but Docker Compose is
development/test tooling only. See
[migration: Compose to systemd](migration-compose-to-systemd.md) for the
cutover procedure.

## Installed filesystem layout

```
/usr/local/bin/
  spark-agent                       # host telemetry agent (repository-owned)
  spark-otel-bridge                 # NATS→OTLP bridge (repository-owned)

/usr/local/lib/spark-signals/
  nats-run.sh                       # production NATS launcher (repository-owned)
  rotate-nats-credentials.sh        # credential rotation helper (repository-owned)

/etc/spark-signals/                 # operator-managed state
  agent.toml                        # deployment-specific agent config (operator-owned)
  agent.env                         # agent secrets/identity (operator-owned)
  bridge.env                        # bridge secrets/target (operator-owned)
  nats.env                          # NATS broker secrets (operator-owned)
  nats-server.conf                  # broker ACLs + var refs (repository-owned default)
  hardware-capabilities/*.toml      # repository-owned defaults
  signal-policies/*.toml            # repository-owned defaults

/etc/systemd/system/
  spark-signals-nats.service        # production NATS broker
  spark-agent.service
  spark-otel-bridge.service
```

Repository-owned artifacts are updated by `install-system.sh` (and by `--replace`
upgrades). Operator-owned files are **never** overwritten by a normal or
`--replace` install.

### Ownership and permissions

| File / directory           | Owner                        | Mode  | Notes                                   |
|----------------------------|------------------------------|-------|-----------------------------------------|
| `/usr/local/bin/*`         | `root:root`                  | `0755`| Executables                             |
| `/usr/local/lib/spark-signals/*` | `root:root`             | `0755`| Helpers                                 |
| `/etc/spark-signals/`      | `root:root`                  | `0755`| Operator config root                    |
| `nats.env`                 | `root:root`                  | `0600`| Broker secrets                          |
| `agent.env`                | `root:spark-signals-agent`   | `0640`| Readable only by the agent group        |
| `bridge.env`               | `root:spark-signals-bridge`  | `0640`| Readable only by the bridge group       |
| `agent.toml`               | `root:root`                  | `0644`| Deployment-specific, non-secret         |
| `nats-server.conf`         | `root:root`                  | `0644`| ACL template with `$SPARK_*` refs, no secrets |

Service users never receive access to unrelated credentials. The launcher
refuses to start if any secret file is a symlink, not root-owned, world-readable
beyond its stated mode, missing, or partially configured. Secrets are never
placed in systemd unit files, command-line arguments, the container's
inspect-visible Environment array, repository files, logs, or diagnostics. The
launcher reads broker secrets from `nats.env`, renders them into a
root-only ephemeral copy of `nats-server.conf` under `/run`, and mounts that
rendered file read-only into the container (no `--env-file`, no `-e`).

## Service dependency and lifecycle behavior

```
spark-signals-nats.service   (broker; Requires=docker.service)
  ↑ Wants/After              (soft: clients pull it in and order after it)
spark-agent.service          (publish-only NATS client)
spark-otel-bridge.service    (subscribe-only NATS client)
```

The clients use `Wants=spark-signals-nats.service` and
`After=spark-signals-nats.service`, **not** `Requires=`. A hard `Requires=`
would tear the clients down whenever the broker is deliberately restarted. The
soft relationship lets NATS application-level reconnect carry the clients
through a short broker restart. systemd remains the authoritative restart
supervisor (the container runs with `--restart=no`, so Docker and systemd never
compete).

The system recovers correctly after: host boot; Docker restart; NATS container
failure; explicit NATS restart; agent restart; and bridge restart. The broker
unit sets `Restart=on-failure` with a bounded `StartLimitIntervalSec`/
`StartLimitBurst`.

## Initial installation

Build the release binaries, review the installer, then install PROGRAM
artifacts and units:

```bash
cargo build --release --workspace
sudo ./deploy/install-system.sh "$PWD"
```

The installer places binaries under `/usr/local/bin`, helpers under
`/usr/local/lib/spark-signals`, units under `/etc/systemd/system`, and seeds
operator defaults under `/etc/spark-signals`. It **does not** start or enable
any service, and it **does not** generate credentials.

## Explicit credential initialization

Create the complete credential set directly under `/etc/spark-signals`:

```bash
sudo SPARK_AGENT_PUBLISH_SUBJECT='spark.v1.<site>.<node>.>' \
  ./deploy/install-system.sh --initialize-credentials
```

This generates the three secret env files with a CSPRNG, sets ownership and
permissions explicitly, writes atomically, never prints values, and refuses to
overwrite an existing complete set. `SPARK_AGENT_PUBLISH_SUBJECT` is
deployment-specific (it encodes this host's site/node) and is not a secret.

### Agent identity and broker ACL invariant

Make the production identity explicit in `agent.env`:

```text
SPARK_SITE=<site>
SPARK_NODE=<node>
```

The broker file must contain exactly the matching prefix:

```text
SPARK_AGENT_PUBLISH_SUBJECT=spark.v1.<site>.<node>.>
```

Do not derive migration values from new installer defaults while an older agent
is still running. A running process retains its original environment even after
the unit file is replaced. Inspect the live process or an observed subject, and
then persist that verified identity. The installer refuses an explicit
identity/ACL mismatch and refuses a complete three-file set with missing or
inconsistent required keys before changing program artifacts.

## Enabling and starting the broker

```bash
sudo systemctl enable spark-signals-nats.service \
  spark-agent.service spark-otel-bridge.service
sudo systemctl start spark-signals-nats.service
sudo systemctl start spark-agent.service spark-otel-bridge.service
```

`install-system.sh --enable-services` enables the units but does not start them;
starting is a separate reviewed step so a cutover can be validated deliberately.

## Service status and logs

```bash
systemctl status spark-signals-nats.service
systemctl status spark-agent.service
systemctl status spark-otel-bridge.service
journalctl -u spark-signals-nats.service -n 100 --no-pager
```

If the broker hits its systemd start limit, inspect the fixed-purpose launcher
message first:

```bash
journalctl -u spark-signals-nats.service --since '-10 minutes' --no-pager -o cat \
  | grep 'nats-run: ERROR'
```

Correct the reported operator state, then perform one reviewed retry:

```bash
sudo systemctl reset-failed spark-signals-nats.service
sudo systemctl start spark-signals-nats.service
```

After start, verify both transport and authorization:

```bash
ss -lnt | grep '127.0.0.1:4222'
journalctl -u spark-signals-nats.service --since '-1 minute' --no-pager \
  | grep 'Publish Violation'
```

The second command should print nothing. A running broker with publish
violations has an identity/ACL mismatch and is not a successful cutover.

## Credential rotation

Rotate one or both credentials without entering the repository:

```bash
sudo /usr/local/lib/spark-signals/rotate-nats-credentials.sh agent
sudo /usr/local/lib/spark-signals/rotate-nats-credentials.sh bridge
sudo /usr/local/lib/spark-signals/rotate-nats-credentials.sh all
```

`all` rotates both credentials in one atomic operation (recommended for the
migration cutover). The helper:

1. validates existing file ownership, modes, syntax, and consistency;
2. generates credentials securely without printing them;
3. updates NATS and the affected client configuration atomically;
4. keeps temporary backups only under a root-only ephemeral directory in `/run`;
5. restarts the broker and only the affected clients;
6. verifies the new credentials are accepted and the previous ones rejected;
7. verifies authorization boundaries (allowed and disallowed publish/subscribe);
8. rolls back configuration and services automatically if validation fails.

It refuses to run unless root and refuses to run under shell tracing. No
credential value crosses argv, logs, world-readable files, or command output.

## Failure behavior and rollback

The rotation helper restores every file it touched from its `/run` backup and
restarts the broker and affected clients to their pre-rotation state if any
post-rotation check fails. The launcher refuses to start on unsafe state rather
than degrading silently. Recovery from partial configuration is covered below.

## Image digest update procedure

The broker image is pinned by exact repo digest in
`/usr/local/lib/spark-signals/nats-run.sh`. To update it:

1. Pull and pin the candidate image on a non-production host; record its
   `sha256:` repo digest.
2. Test the candidate against the ACL and reconnect checks
   (`deploy/tests/acl-check.sh`, `deploy/tests/reconnect-dev.sh`).
3. Update the `NATS_IMAGE` digest in `deploy/lib/nats-run.sh` and note the
   provenance in `CHANGELOG.md`.
4. Reinstall the helper (`install-system.sh --replace`) and restart
   `spark-signals-nats.service`.

Never adopt a floating tag (`nats:2-alpine`); the launcher refuses it.

## Recovery from partial configuration

If a credential file is missing, symlinked, or partially configured:

- The launcher and rotation helper both refuse to proceed and name the offending
  file and the check that failed without printing values.
- To rebuild a genuine partial set, review and preserve any recoverable values,
  then run `install-system.sh --reset-credentials`. It regenerates all three
  files and refuses to overwrite a complete set. Ordinary initialization also
  refuses partial state.
- To restore a single file from operator backups, place it with the exact owner
  and mode listed above; the launcher will accept it once consistent.

## Uninstallation boundaries

Removing repository-owned artifacts does not destroy operator state:

- Safe to remove (PROGRAM): `/usr/local/bin/spark-agent`,
  `/usr/local/bin/spark-otel-bridge`, `/usr/local/lib/spark-signals/*`, and the
  three systemd units (after `systemctl disable --now`).
- **Preserved by default** (operator state): everything under
  `/etc/spark-signals`, including `nats.env`, `agent.env`, `bridge.env`, and
  `agent.toml`. These hold deployment identity and secrets; remove them only
  with an explicit, separate decision.
- The `spark-signals-agent`, `spark-signals-bridge` system accounts and
  `/var/lib/spark-signals` may be removed after the services are disabled and
  the operator state is no longer needed.

## Proving production works with the checkout absent

After installation, the services resolve only `/usr/local` and `/etc`. To prove
independence from the checkout:

```bash
sudo systemctl stop spark-signals-nats.service
mv ~/projects/spark-signals-deploy ~/projects/spark-signals-deploy.aside
sudo systemctl start spark-signals-nats.service
sudo systemctl restart spark-agent.service spark-otel-bridge.service
systemctl is-active spark-signals-nats.service spark-agent.service spark-otel-bridge.service
# restore the checkout when done
mv ~/projects/spark-signals-deploy.aside ~/projects/spark-signals-deploy
```

The broker, agent, and bridge must remain active with the checkout renamed.
