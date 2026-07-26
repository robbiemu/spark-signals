# Migration: Compose deployment to installed systemd NATS

This is a concrete, reversible migration procedure for moving the Spark Signals
NATS Core broker from the legacy Compose-managed deployment to the installed
`spark-signals-nats.service`. It targets `spark-885a` but generalizes to any
single host currently running the Compose broker.

> [!IMPORTANT]
> Review every command before running it with root privileges. Do not begin the
> migration until you have read this entire document. **No credential values
> appear anywhere in this document.** Do not print, log, or commit credentials
> at any step.

## Context

The legacy deployment runs the broker from
`~/projects/spark-signals/deploy/nats/compose.yml` (an older, non-Git staging
tree) using ignored plaintext credentials under `deploy/runtime`. The live
broker also mounts an older `nats-server.conf` that has drifted from the
checked-in configuration, and the checked-in configuration has itself been
corrected in this release to use enforceable `allow`/`deny` permission maps
(the prior bare `publish:`/`subscribe:` syntax was not enforced by NATS
2.10+). The migration eliminates both forms of drift by adopting the corrected
checked-in `nats-server.conf` under `/etc/spark-signals/nats-server.conf`, and
it makes production independent of the Git checkout and `deploy/runtime`.

The currently observed production image is `nats:2-alpine`, which resolves to
repo digest
`sha256:c11af972c99ae542de8925e6a7d9c533aa1eb039660420d2074beed6089b3bf0`.
The installed launcher pins this exact digest. **Verify the digest against the
live image before adopting it** (see step 5); do not pull or replace the live
image as part of planning.

## Prerequisites

- Root on `spark-885a` (sudo).
- Docker, with the pinned `nats` image already present locally (the launcher
  never pulls).
- The new repository state built and validated on the host:
  ```bash
  cargo fmt --all -- --check
  cargo clippy --workspace --all-targets -- -D warnings
  cargo test --workspace
  cargo build --release --workspace
  bash -n deploy/*.sh deploy/lib/*.sh deploy/tests/*.sh
  SPARK_SIGNALS_INTEGRATION=1 ./deploy/tests/run-tests.sh
  ```
- Both currently deployed NATS credentials are to be rotated during this
  migration. Treat them as sensitive throughout.

## Procedure

### 1. Build and validate the new repository state

Complete the prerequisites above on `spark-885a`. Confirm the release binaries
are Linux AArch64 ELF executables:
```bash
file target/release/spark-agent target/release/spark-otel-bridge
```

### 2. Snapshot the actual live credential sources for rollback

On the legacy Spark deployment, the clients read `agent.env` and `bridge.env`
from `/etc/spark-signals`, while the Compose broker reads `nats.env` from the
legacy deployment tree. Snapshot those actual sources before copying or
replacing anything. Capture one explicit rollback directory so every later step
references the same path:
```bash
RB=$(date -u +%Y%m%dT%H%M%SZ)
ROLLBACK_DIR="/root/spark-signals-rollback-$RB"
sudo install -d -m 0700 "$ROLLBACK_DIR"
sudo test -f ~/projects/spark-signals/deploy/runtime/nats.env
sudo test -f /etc/spark-signals/agent.env
sudo test -f /etc/spark-signals/bridge.env
sudo cp -a ~/projects/spark-signals/deploy/runtime/nats.env \
  "$ROLLBACK_DIR/legacy-nats.env"
sudo cp -a /etc/spark-signals/agent.env \
  /etc/spark-signals/bridge.env \
  "$ROLLBACK_DIR/"
sudo cp -a /etc/spark-signals/agent.toml "$ROLLBACK_DIR/" 2>/dev/null || true
printf 'rollback snapshot: %s\n' "$ROLLBACK_DIR"
```

Record `$ROLLBACK_DIR`; the rollback procedure below restores from exactly this
path.

### 3. Assemble the current complete credential set under `/etc`

Install the broker’s currently active credential file under `/etc` without
printing it. This does not rotate anything yet: it makes the new systemd broker
and the already-installed clients read one complete, matching operator state
during cutover.

```bash
sudo install -m 0600 ~/projects/spark-signals/deploy/runtime/nats.env \
  /etc/spark-signals/nats.env
sudo chown root:root /etc/spark-signals/nats.env
sudo chmod 0600 /etc/spark-signals/nats.env
sudo chown root:spark-signals-agent /etc/spark-signals/agent.env
sudo chmod 0640 /etc/spark-signals/agent.env
sudo chown root:spark-signals-bridge /etc/spark-signals/bridge.env
sudo chmod 0640 /etc/spark-signals/bridge.env
```

Do not use `--initialize-credentials` here: a complete live set already exists,
and initialization correctly refuses to overwrite it. Both credentials are
rotated together after the new broker is running with this current set.

### 4. Install new program artifacts and systemd unit (leave the unit disabled)

The installer refuses partial credentials before changing PROGRAM artifacts,
which is why steps 2–3 assemble the complete current set first.

```bash
sudo ./deploy/install-system.sh "$PWD" --replace
```

This installs binaries under `/usr/local/bin`, helpers under
`/usr/local/lib/spark-signals`, the units under `/etc/systemd/system`, and the
tracked `nats-server.conf` plus capability/policy defaults under
`/etc/spark-signals`. It does **not** enable or start any service, and it does
**not** generate credentials.

### 5. Verify installed files, permissions, and image availability

```bash
ls -l /usr/local/bin/spark-agent /usr/local/bin/spark-otel-bridge
ls -l /usr/local/lib/spark-signals/
ls -l /etc/spark-signals/
systemd-analyze verify /etc/systemd/system/spark-signals-nats.service \
  /etc/systemd/system/spark-agent.service /etc/systemd/system/spark-otel-bridge.service
docker image inspect nats@sha256:c11af972c99ae542de8925e6a7d9c533aa1eb039660420d2074beed6089b3bf0 >/dev/null \
  && echo "pinned image present"
```

Confirm the digest matches the live image currently in use:
```bash
docker images --digests | grep -E '^nats\s+2-alpine'
```

### 6. Stop the old Compose-managed broker

```bash
docker compose -f ~/projects/spark-signals/deploy/nats/compose.yml down
```
Confirm the old container (`nats-nats-1`) is gone and that no unrelated
container was affected:
```bash
docker ps --filter name=nats
```

### 7. Start the new systemd-managed broker

```bash
sudo systemctl start spark-signals-nats.service
sudo systemctl status spark-signals-nats.service
```

### 8. Restart the agent and OTEL bridge as required

```bash
sudo systemctl restart spark-agent.service spark-otel-bridge.service
```

### 9. Verify

Confirm each of the following without printing credential values:

- **NATS port is loopback only:** the broker listens on `127.0.0.1:4222`.
  ```bash
  ss -lntp | grep 4222   # bound to 127.0.0.1, not 0.0.0.0
  ```
- **Fresh agent and bridge credentials replace the legacy credentials.** Run
  the rotation helper now. It changes both identities transactionally, proves
  the fresh credentials are accepted, and proves the previous credentials are
  rejected:
  ```bash
  sudo /usr/local/lib/spark-signals/rotate-nats-credentials.sh all
  ```
- **Old credentials are rejected.** Verified by the rotation helper above.
- **Agent publish ACLs work.** Verified by the rotation helper's publish probe
  (a concrete permitted subject succeeds and a concrete forbidden subject is
  denied).
- **Bridge subscription ACLs work.** The rotation helper authenticates the
  bridge; the full subscribe/publish permission boundaries (bridge subscribes
  `spark.v1.>` and cannot publish) are verified independently with
  `deploy/tests/acl-check.sh`.
- **Telemetry is fresh** and **OTLP forwarding continues.**
  ```bash
  journalctl -u spark-agent.service -n 50 --no-pager
  journalctl -u spark-otel-bridge.service -n 50 --no-pager
  ./deploy/test-reconnect.sh          # production reconnect, opt-in
  ```
- **No unexpected containers were changed.**
  ```bash
  docker ps                            # only spark-signals-nats; no stray containers
  ```

### 10. Enable the systemd service only after validation

```bash
sudo systemctl enable spark-signals-nats.service \
  spark-agent.service spark-otel-bridge.service
```

### 11. Retire the old Compose directory and ignored runtime secrets after observation

After a successful observation period (recommended: at least one full telemetry
cycle plus a deliberate broker restart under the new service), retire the legacy
sources:

```bash
# Only after confident observation:
mv ~/projects/spark-signals ~/projects/spark-signals.retired
```

Keep the rollback credential snapshot (step 2) until you are certain you will
not roll back, then shred it with an explicit decision.

## Rollback

If validation fails at any step, restore the previous broker, credentials, and
clients:

1. Stop the new broker and clients:
   ```bash
   sudo systemctl stop spark-signals-nats.service \
     spark-agent.service spark-otel-bridge.service
   sudo systemctl disable spark-signals-nats.service 2>/dev/null || true
   ```
2. Restore `agent.env` and `bridge.env` from `$ROLLBACK_DIR` into
   `/etc/spark-signals`. Restore `$ROLLBACK_DIR/legacy-nats.env` to both the
   legacy Compose runtime path and `/etc/spark-signals/nats.env`, without
   printing any contents. Restore the documented owners and modes (`nats.env`
   root:root 0600; `agent.env` root:spark-signals-agent 0640; `bridge.env`
   root:spark-signals-bridge 0640).
3. Restart the legacy Compose broker:
   ```bash
   docker compose -f ~/projects/spark-signals/deploy/nats/compose.yml up -d
   ```
4. Restart the legacy clients as they were operated before the migration.
5. Confirm telemetry and OTLP forwarding are restored.

The rotation helper also rolls back automatically if its own post-rotation
checks fail, so a failed `rotate-nats-credentials.sh all` does not leave the
system in a mixed state.
