# Binflux

Binflux is a Rust MySQL change data capture engine. It reads MySQL row-based binary logs, assembles committed INSERT/UPDATE/DELETE changes, and stores a durable checkpoint. It can write JSON Lines to stdout or deliver events to a Kafka-compatible broker. Phase 2 adds opt-in GTID restart, schema fingerprints with supported single-column `ALTER TABLE` changes, configurable reconnect retries, and an optional Prometheus endpoint.

## Build and quick start

Requires stable Rust with edition 2024 support.

```sh
cargo build --release
cp binflux.example.yaml binflux.yaml
export BINFLUX_MYSQL_PASSWORD='your-replication-user-password'
binflux validate --config binflux.yaml
binflux source check --config binflux.yaml
binflux run --config binflux.yaml --sink stdout
```

The replication account needs `REPLICATION SLAVE` (or its server-version equivalent) and read access to `information_schema.columns`. The source must have binary logging enabled with `binlog_format=ROW`. TLS is required. Binflux verifies the server certificate against platform roots by default; set `source.tls_ca_cert` to a PEM CA bundle for a private CA. The replication reader and metadata client both verify certificates and host names. Passwords are read from the configured environment variable and never logged.

With no checkpoint or explicit initial position, Binflux starts at the current end of the source binary log. It does not take an initial snapshot. The example configuration captures only the `shop` database. `include_databases: []` captures all databases. Within the included databases, `source.include_tables` and `source.exclude_tables` select tables by `database.table` pattern (`*` matches any run of characters within a name; exclusion wins). `source.exclude_columns` removes columns by `database.table.column` pattern from `before`/`after` images and from the emitted schema. Primary-key columns are never removed, because Kafka keys and partitioning depend on them, so a pattern that matches one is logged and ignored for that column. `schema_version` still fingerprints the full source table. DDL handling is per database, so DDL on an excluded table in an included database is still subject to the DDL rules below.

## Commands

```sh
binflux init --output binflux.yaml
binflux validate --config binflux.yaml
binflux source check --config binflux.yaml
binflux run --config binflux.yaml --sink stdout
binflux run --config binflux.yaml --sink kafka
binflux status --config binflux.yaml
binflux checkpoint show --config binflux.yaml
binflux checkpoint reset --config binflux.yaml --yes
```

Checkpoint reset deletes the restart position. The explicit `--yes` flag is required.

## Delivery and current limits

Delivery is at-least-once. Binflux writes and flushes the complete transaction to stdout before atomically replacing the checkpoint. Kafka delivery waits for the broker's `acks=all` response before replacing the checkpoint. A crash or checkpoint write failure after Kafka acknowledges can replay the same transaction. Consumers should deduplicate by `event_id` when they need idempotent processing. Kafka and the local checkpoint cannot participate in one atomic commit, so exactly-once delivery is not claimed.

Transaction buffering, source event count, and queued source wire bytes are bounded. `max_event_bytes` rejects oversized individual events, while `max_buffered_bytes` applies a byte budget to queued binlog frames (a proxy for decoded memory, which also includes parser and Rust object overhead). If a transaction exceeds its configured event or byte limit, Binflux stops without checkpointing it. Slow stdout blocks processing and eventually blocks the bounded reader channel. Reconnection starts at the last durable position (or GTID set when enabled); partial in-memory transactions are discarded and replayed. On Unix, an advisory lock next to the checkpoint prevents two Binflux processes from using the same checkpoint concurrently; the OS releases it automatically after a crash.

The reliability suite passes against MySQL 8.0 (8.0.46), 8.4 and 9.x (9.7.4); `scripts/test-mysql-versions.sh [IMAGE...]` reruns it against any `mysql:` image (the compose MySQL image is selected with `BINFLUX_MYSQL_IMAGE`). MariaDB compatibility has not been verified. GTID restart is opt-in and requires `gtid_mode=ON`; see [Phase 2 reliability](docs/phase2-reliability.md) before enabling it with an existing checkpoint. Single-column `ALTER TABLE` add/drop/modify/change/rename statements are accepted; unsupported DDL stops the stream. XA transactions, compressed `TRANSACTION_PAYLOAD_EVENT`s, partial JSON updates, and unknown events also stop safely. By default each row event includes the column metadata and a stable schema fingerprint; the opt-in compact format sends the metadata once per schema version instead (see [Output formats](docs/output-format.md)). UTF-8 and ASCII string columns emit text when valid; other character sets and binary strings emit a `$base64` object. Blob and JSON bytes are emitted as `$base64`; temporal timestamps preserve their source microsecond integer. Unsigned integer values are converted using table metadata. Partial row images remain sparse maps.

To expose Prometheus metrics, set `metrics.listen_address` (the example binds to `127.0.0.1:9090`) and scrape `/metrics`. The same listener serves `/health`, which returns 200 while the process is running (liveness), and `/ready`. `/ready` returns 200 only while the binlog source is connected and the sink is accepting deliveries, and 503 otherwise: before the first connection, after a delivery failure and during a retry backoff. Its JSON body reports `source_connected`, `sink_ready`, `in_flight_transactions` and `seconds_since_checkpoint`. Sink metrics include `binflux_sink_ready`, `binflux_sink_in_flight_transactions`, `binflux_sink_ack_latency_seconds` (commit-to-acknowledgement summary), `binflux_sink_delivery_failures_total` and `binflux_sink_restarts_total`. The endpoint has no authentication; bind it to localhost or protect it with a trusted network boundary.

## Kafka sink

The Kafka sink supports Apache Kafka and Kafka protocol-compatible brokers such as Redpanda. Set `kafka.bootstrap_servers`, `kafka.topic`, and `kafka.partition`, then run `binflux run --config binflux.yaml --sink kafka`. The topic and selected partition must already exist. Each record contains the same CDC JSON event used by stdout, uses a database/table/primary-key JSON key when a complete primary key is available (otherwise its stable event ID), and includes `binflux-event-id`, `binflux-database`, and `binflux-table` headers. The topic accepts Maxwell-style `%{database}` and `%{table}` substitutions for routing tables to separate topics. Set `kafka.partition_by` to `database`, `table`, or `primary_key` to deterministically spread records across the topic's existing partitions while preserving ordering for that key; `fixed` (the default) sends records to the configured partition.

Binflux keeps up to `pipeline.max_in_flight_transactions` source transactions awaiting Kafka acknowledgements (default 8). It enqueues records in source order to per-partition batch producers, which can keep multiple produce requests in flight while their delivery acknowledgements are pending. Each transaction retains its delivery futures, and Binflux advances the in-memory checkpoint only through the highest consecutive transaction whose records are acknowledged. The durable checkpoint is written every `checkpoint.flush_interval_ms` (default 1000 ms) and on graceful shutdown, so a crash can replay acknowledged events from the last flush interval; it cannot skip an unacknowledged transaction. Kafka producer transactions and cross-system exactly-once coordination are not implemented. See [Kafka delivery and testing](docs/kafka-delivery.md) for the acknowledgement contract and a manual end-to-end test.

TLS uses the bundled WebPKI root set when `kafka.tls: true`. SASL supports `PLAIN`, `SCRAM-SHA-256`, and `SCRAM-SHA-512`; credentials are read from the configured environment variable names, and SASL requires TLS. OAuth and custom Kafka CA bundles are not supported yet. Hash partitioning preserves per-key order, but events in one MySQL transaction may span Kafka partitions; Binflux waits for all relevant produce acknowledgements before updating its checkpoint. See the [Maxwell comparison](docs/maxwell-comparison.md) for adopted Kafka patterns and the next reliability work.

## HTTP sink

`binflux run --config binflux.yaml --sink http` POSTs each committed transaction to `http.url` as one `application/x-ndjson` request. In compact output, schema records come first, then one row event per line. Transactions with no emitted rows, such as filtered tables or DDL, send no request. A 2xx response is the acknowledgement. Any other status, a connection error, or exceeding `http.timeout_ms` (default 30 s) fails the delivery, which stops Binflux, or restarts it from the checkpoint under `pipeline.delivery_retries`. Requests are sent one transaction at a time, in source order. The `Binflux-First-Event-Id`, `Binflux-Last-Event-Id` and `Binflux-Event-Count` headers are stable across replays, so receivers can use them to deduplicate at-least-once deliveries. `http.headers` adds fixed headers. `http.authorization_env` names an environment variable holding the `Authorization` value, so secrets stay out of the YAML file.

The protocol adapter is vendored under `vendor/mysql-binlog-connector-rust` because upstream's rustls implementation accepted any server certificate. Binflux uses a local patch that validates certificates using web roots or `source.tls_ca_cert`. See [the architecture proposal](docs/architecture-proposal.md) and [delivery guarantees](docs/delivery-guarantees.md).

## Integration test

The real-server smoke test builds a MySQL 8.4 container with ROW binlogs and TLS, then verifies INSERT/UPDATE/DELETE delivery and restart recovery:

```sh
./scripts/test-mysql-integration.sh
```

It uses a disposable Docker volume and removes it on exit. The certificates under `tests/certs` are test-only. Do not reuse them outside this test.

The reliability suite uses a separate Compose project, disposable volume, and dynamically selected host port. It covers commit boundaries, multi-row and large transactions, NULL/DECIMAL/JSON/blob decoding, binlog rotation, MySQL interruption and reconnect, process crash recovery, stable duplicate replay IDs, downstream write failure before checkpoint advancement, and graceful shutdown:

```sh
./scripts/test-mysql-reliability.sh
```

The Kafka failure suite adds a disposable Redpanda broker (Compose profile `kafka`). It verifies hash-partitioned delivery across several partitions, a transaction whose produce fails on one topic while succeeding on another (no checkpoint advance, full delivery after the fix and a restart), and a broker outage mid-stream (delivery fails within `kafka.message_timeout_ms`, no checkpoint advance, no loss after recovery):

```sh
./scripts/test-kafka-failures.sh
```

## Release archives

`scripts/build-release.sh linux` builds a static `x86_64-unknown-linux-musl` binary in Docker (works from any host), and `scripts/build-release.sh native` builds for the local machine with the installed toolchain, for example on macOS. Each writes `dist/binflux-<version>-<target>.tar.gz` (binary, README, LICENSE, example config) and a `.sha256` file next to it.

## Development checks

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
```
