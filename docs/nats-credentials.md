# NATS credentials and subject permissions

The deployed single-host profile uses generated username/password credentials
and binds NATS to loopback. The agent may publish only
`spark.v1.example.spark-node-01.>` and cannot subscribe. The bridge may subscribe to
`spark.v1.>` and cannot publish. The production broker is the installed
`spark-signals-nats.service`. Its launcher
(`/usr/local/lib/spark-signals/nats-run.sh`) reads the secrets from
`/etc/spark-signals/nats.env`, renders a concrete configuration with those
secrets substituted into a root-only ephemeral file under `/run`, and mounts
that rendered file read-only. The checked-in ACL configuration
(`deploy/nats/nats-server.conf`, installed to `/etc/spark-signals/nats-server.conf`)
uses explicit `allow`/`deny` permission maps so the agent is genuinely
publish-only and the bridge genuinely subscribe-only. See
[operations](operations.md) for the installed layout.

Both binaries also accept a NATS `.creds` file through `NATS_CREDENTIALS` or
`--nats-credentials`. A credentials file combines a user JWT with its private
user NKey seed; it must be treated as a secret, stored outside the repository,
and mode `0600`. This is the intended multi-host upgrade path.

One possible `nsc` bootstrap is:

```console
nsc add operator --name spark-signals
nsc add account --name telemetry
nsc add user --name spark-node-01-agent \
  --allow-pub 'spark.v1.example.spark-node-01.>' --deny-sub '>'
nsc add user --name otel-bridge \
  --allow-sub 'spark.v1.>' --deny-pub '>'
nsc generate config --nats-resolver > resolver.conf
```

`nsc add user` writes each user credential file beneath its configured NKeys
directory. Set `NATS_CREDENTIALS` in the corresponding runtime environment file
and remove `NATS_USER`/`NATS_PASSWORD`. The existing Rust client path loads the
JWT and seed from the credentials file and supports the same reconnect replay.

For a production operator, use account/operator signing keys, back up the JWT
store separately from the private NKeys store, rotate users independently, and
distribute only each node's credential file. The server resolver configuration
and account JWT deployment should be tested in a staging security domain before
replacing the loopback profile.

For the production username/password profile, `SPARK_AGENT_PUBLISH_SUBJECT`
is set in `/etc/spark-signals/nats.env` (root-owned, mode `0600`) to the exact
site/node prefix the agent is allowed to publish, including the terminal `>`.
It is created by `install-system.sh --initialize-credentials`. The development
Compose profile keeps its own ephemeral copy in `deploy/nats/nats.env.dev`.

Client TLS is independent of the identity mechanism. `NATS_CA` or `--nats-ca`
adds a private CA and requires TLS. A remotely reachable broker should require
TLS and deliberate firewall exposure; the repository example remains loopback
only.
