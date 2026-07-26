<img width="2172" height="724" alt="Spark Signals" src="https://github.com/user-attachments/assets/2af982ed-16c5-472f-8b8b-b352cdc25dff" />

# Spark Signals

Spark Signals is lightweight, host-native telemetry for NVIDIA DGX Spark.
It observes Linux, NVIDIA, configured systemd services, and local model servers,
then publishes versioned health signals through NATS Core. A separate bridge
converts those signals to OTLP metrics and logs.

Missing measurements remain explicitly unavailable instead of becoming
misleading zeroes.

## What it provides

- `spark-agent`: a non-root collector with no listening port.
- `spark-otel-bridge`: a bounded NATS-to-OTLP metrics and logs bridge.
- Linux, NVIDIA, service, and model-server health signals.
- Authenticated NATS transport with reconnect and state replay.
- Standard OTLP and authenticated Maple export targets.
- A durable system installation that does not depend on a Git checkout.

## Version 0.2

Version 0.2 makes the local NATS broker a supported production service:

- programs and helpers install under `/usr/local`;
- configuration and credentials live under `/etc/spark-signals`;
- systemd manages the broker, agent, and OTEL bridge;
- credentials can be initialized and rotated without printing them;
- failed rotations restore the complete prior credential set; and
- Docker Compose is reserved for development and testing.

See the [changelog](CHANGELOG.md) for release details and the
[roadmap](ROADMAP.md) for remaining work.

## Install

Build the release binaries:

```console
cargo build --release --workspace
```

Install programs, helpers, and systemd units:

```console
sudo ./deploy/install-system.sh "$PWD"
```

Create the initial credential set:

```console
sudo SPARK_AGENT_PUBLISH_SUBJECT='spark.v1.<site>.<node>.>' \
  ./deploy/install-system.sh --initialize-credentials
```

Add the deployment-specific `/etc/spark-signals/agent.toml`, review the
installed state, then enable and start the services:

```console
sudo systemctl enable spark-signals-nats.service \
  spark-agent.service spark-otel-bridge.service
sudo systemctl start spark-signals-nats.service
sudo systemctl start spark-agent.service spark-otel-bridge.service
```

Existing Compose deployments should follow the reversible
[migration guide](docs/migration-compose-to-systemd.md) instead of using the
new-install sequence above.

## Documentation

- [User guide](docs/user-guide.md) — configuration and day-to-day use
- [Operations](docs/operations.md) — installation, upgrades, rotation, and recovery
- [Security model](docs/security-model.md) — identities, files, and trust boundaries
- [Signal schema](docs/schema-v1.md) — envelopes, subjects, and compatibility
- [Model-server adapters](docs/llm-adapters.md) — supported inference endpoints
- [OTEL targets](docs/otel-target-plugins.md) — export architecture and targets

## Validate

```console
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
sudo SPARK_SIGNALS_INTEGRATION=1 ./deploy/tests/run-tests.sh
```

## License

MIT
