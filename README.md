<p align="center">
  <img src="docs/assets/logo.svg" alt="Binflux logo" width="96" height="96">
</p>

<h1 align="center">Binflux</h1>

**Stream every MySQL change to Kafka or HTTP, in order, without losing one.**

Binflux is a change data capture (CDC) engine written in Rust. It reads MySQL's binary log the way a replica does, turns each committed `INSERT`, `UPDATE` and `DELETE` into a JSON event, and delivers it to Kafka, an HTTP endpoint or stdout. It moves its checkpoint only after the destination confirms delivery, so a crash can repeat a change but never lose one.

- **Fast and small:** matches Maxwell's throughput and beats Debezium's, using about 9.5 MB of memory (Maxwell about 250 MB, Debezium about 740 MB). See [Benchmarks](#benchmarks).
- **Safe by construction:** commit-only delivery, in-order checkpoints after acknowledgement, bounded memory, and fail-stop on anything ambiguous.
- **One binary, one YAML file:** no JVM, no Kafka Connect, no extra database for offsets.

## Contents

- [Quick start (5 minutes)](#quick-start-5-minutes)
- [What an event looks like](#what-an-event-looks-like)
- [Connecting to your own MySQL](#connecting-to-your-own-mysql)
- [Commands](#commands)
- [Configuration](#configuration)
- [Sinks: Kafka, HTTP, stdout](#sinks)
- [Delivery guarantees and limits](#delivery-guarantees-and-limits)
- [Monitoring](#monitoring)
- [Testing](#testing)
- [Benchmarks](#benchmarks)
- [Documentation](#documentation)
- [Contributing and license](#contributing-and-license)

## Quick start (5 minutes)

You need Rust (stable, with edition 2024 support) and Docker. The repository ships a MySQL 8.4 container with binary logging and TLS already set up, and `binflux.example.yaml` is configured to talk to it.

```sh
git clone https://github.com/akgupta-47/Binflux.git binflux && cd binflux
cargo build --release

# 1. Start the bundled MySQL (port 3306; use BINFLUX_MYSQL_PORT=13306 if 3306 is taken,
#    and set source.port to match in binflux.yaml).
export BINFLUX_MYSQL_PASSWORD=binflux-test-only
docker compose up -d --build --wait mysql

# 2. Create a table before binflux starts (binflux stops safely on DDL it does not support).
docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h127.0.0.1 -ubinflux shop' \
  <<<"CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(40), email VARCHAR(80));"

# 3. Configure and check the connection.
cp binflux.example.yaml binflux.yaml
./target/release/binflux validate --config binflux.yaml
./target/release/binflux source check --config binflux.yaml

# 4. Stream changes to your terminal.
./target/release/binflux run --config binflux.yaml --sink stdout
```

In a second terminal, change some data and watch the events appear in the first one:

```sh
export BINFLUX_MYSQL_PASSWORD=binflux-test-only
docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h127.0.0.1 -ubinflux shop' <<'SQL'
INSERT INTO customers VALUES (1, 'Ada', 'ada@example.com');
UPDATE customers SET email = 'ada@lovelace.dev' WHERE id = 1;
DELETE FROM customers WHERE id = 1;
SQL
```

Stop binflux with Ctrl+C; it finishes in-flight deliveries and saves its checkpoint. Run it again and it resumes where it stopped (`binflux status --config binflux.yaml` shows the position). Clean up with `docker compose down --volumes`.

The certificates under `tests/certs` are test-only. Never reuse them outside local testing.

## What an event looks like

The `UPDATE` above, as binflux emits it in the default `full` format:

```json
{
  "event_id": "1:mysql-bin.000003:1089:0",
  "source": { "database": "shop", "table": "customers", "server_id": 1 },
  "operation": "UPDATE",
  "timestamp_unix_seconds": 1796132456,
  "transaction_id": "ab47278d-ed8c-11f1-bc62-feb84d6cefd8:12",
  "schema_version": "sha256:86ad2628afe93c2b1274f44ad1d135d98bffee660df8ca7af49d8b94c78a0546",
  "schema": [
    { "name": "id", "sql_type": "int", "unsigned": false, "binary": false, "primary_key": true },
    { "name": "name", "sql_type": "varchar(40)", "unsigned": false, "binary": false, "primary_key": false },
    { "name": "email", "sql_type": "varchar(80)", "unsigned": false, "binary": false, "primary_key": false }
  ],
  "position": { "binlog_file": "mysql-bin.000003", "binlog_position": 1089 },
  "row_ordinal": 0,
  "before": { "email": "ada@example.com", "id": 1, "name": "Ada" },
  "after": { "email": "ada@lovelace.dev", "id": 1, "name": "Ada" }
}
```

- `event_id` is stable across replays: use it to deduplicate.
- `transaction_id` is the MySQL GTID of the transaction.
- `schema_version` is a fingerprint of the table's columns; it changes when the table is altered.

With `output.format: compact`, binflux sends the column list once per schema version as a separate record, drops `position` unless you ask for it, and keeps only the changed columns in an UPDATE's `before`. That halves the data volume:

```json
{"record_type":"schema","schema_version":"sha256:86ad…","database":"shop","table":"customers","schema":[…]}
{"event_id":"1:mysql-bin.000003:2071:0","source":{"database":"shop","table":"customers","server_id":1},"operation":"UPDATE","timestamp_unix_seconds":1796132472,"transaction_id":"ab47278d-…:15","schema_version":"sha256:86ad…","row_ordinal":0,"before":{"email":"grace@example.com"},"after":{"email":"grace@navy.mil","id":2,"name":"Grace"}}
```

See [Output formats](docs/output-format.md). Value encoding: UTF-8 and ASCII string columns emit text when valid; other character sets and binary strings emit a `$base64` object. Blob and JSON bytes are emitted as `$base64`; temporal timestamps keep their source microsecond integer. Unsigned integers are converted using table metadata. Partial row images remain sparse maps.

## Connecting to your own MySQL

- **Server:** MySQL 8.0, 8.4 or 9.x with binary logging on and `binlog_format=ROW` (`binlog_row_image=FULL` recommended). GTID restart additionally needs `gtid_mode=ON`. MariaDB has not been verified.
- **User:** `REPLICATION SLAVE` and `REPLICATION CLIENT` (or the server-version equivalents), plus read access to `information_schema.columns`.
- **TLS** is required. Binflux verifies the server certificate and host name against platform roots, or against `source.tls_ca_cert` (a PEM CA bundle) for a private CA. Both the replication reader and the metadata client verify certificates.
- **Password:** read from the environment variable named by `source.password_env` (default `BINFLUX_MYSQL_PASSWORD`); never put it in YAML. Passwords are never logged.
- **Starting point:** with no checkpoint and no `source.initial_file`/`initial_position`, binflux starts at the current end of the binlog. It does not take an initial snapshot of existing rows.

## Commands

```sh
binflux init --output binflux.yaml            # write an example config
binflux validate --config binflux.yaml        # check the config
binflux source check --config binflux.yaml    # check MySQL connectivity and binlog settings
binflux run --config binflux.yaml --sink stdout | kafka | http
binflux status --config binflux.yaml          # last committed position
binflux checkpoint show --config binflux.yaml
binflux checkpoint reset --config binflux.yaml --yes
```

`checkpoint reset` deletes the restart position; the explicit `--yes` flag is required.

## Configuration

Everything lives in one YAML file; [`binflux.example.yaml`](binflux.example.yaml) lists every setting with comments.

| Section | What you set there |
|---|---|
| `source` | MySQL host, port, user, TLS CA, `server_id`, GTID restart, reconnect backoff, and which data to capture (below) |
| `checkpoint` | Checkpoint file path and how often it is flushed (`flush_interval_ms`, default 1000) |
| `pipeline` | Memory and queue bounds, in-flight transaction limit, and the delivery retry policy |
| `output` | `format: full` (default) or `compact`, `include_position`, `schema_topic` |
| `kafka` | Brokers, topic, partitioning, compression, batching, timeouts, TLS, SASL |
| `http` | URL, timeout, extra headers, authorization from an environment variable |
| `metrics` | `listen_address` for `/metrics`, `/health` and `/ready` |

**Choosing what to capture.** `source.include_databases` lists databases (the example captures only `shop`; `[]` captures all). Within them, `source.include_tables` and `source.exclude_tables` select tables by `database.table` pattern (`*` matches any run of characters within a name; exclusion wins). `source.exclude_columns` removes columns by `database.table.column` pattern from `before`/`after` and from the emitted schema. Primary-key columns are never removed, because Kafka keys and partitioning depend on them; a pattern that matches one is logged and ignored for that column. `schema_version` still fingerprints the full source table. DDL handling is per database, so DDL on an excluded table in an included database is still subject to the DDL rules below.

## Sinks

### Kafka (`--sink kafka`)

Works with Apache Kafka and Kafka-compatible brokers such as Redpanda. Set `kafka.bootstrap_servers`, `kafka.topic` and `kafka.partition`. The topic and selected partition must already exist.

- **Records:** the same JSON event as stdout. The key is a database/table/primary-key JSON object when a complete primary key is available (otherwise the stable event ID). Headers: `binflux-event-id`, `binflux-database`, `binflux-table`.
- **Routing:** `kafka.topic` accepts Maxwell-style `%{database}` and `%{table}` substitutions.
- **Partitioning:** `kafka.partition_by` is `fixed` (default: the configured partition), `database`, `table` or `primary_key`, which hash records across the topic's existing partitions while preserving order per key. Events of one MySQL transaction may span partitions; binflux waits for all of them before checkpointing. Partition metadata is cached when a topic is first used, so restart binflux after changing a topic's partition count.
- **Throughput:** `kafka.compression` (`none` by default; `gzip`, `lz4`, `snappy`, `zstd`), `kafka.batch_max_bytes` (default 16 KiB) and `kafka.linger_ms` (default 5). `lz4` with a 512 KiB batch is what the benchmarks use.
- **Acknowledgement:** binflux requests `acks=all`. Up to `pipeline.max_in_flight_transactions` transactions (default 8) await acknowledgement at once; the checkpoint advances only through the highest consecutive acknowledged transaction. Every Kafka request (connection, metadata, produce) has a deadline of `kafka.message_timeout_ms` (default 30 s), so a broker outage becomes a delivery failure rather than a stall.
- **Security:** `kafka.tls: true` uses the bundled WebPKI roots. SASL supports `PLAIN`, `SCRAM-SHA-256` and `SCRAM-SHA-512` with credentials read from the named environment variables, and requires TLS. OAuth and custom Kafka CA bundles are not supported yet.

Details and a manual end-to-end test: [Kafka delivery](docs/kafka-delivery.md).

### HTTP (`--sink http`)

POSTs each committed transaction to `http.url` as one `application/x-ndjson` request: compact-mode schema records first, then one event per line. Transactions with no emitted rows (filtered tables, DDL) send no request. A 2xx response is the acknowledgement; any other status, a connection error or exceeding `http.timeout_ms` (default 30 s) fails the delivery. Requests go one transaction at a time, in source order. The `Binflux-First-Event-Id`, `Binflux-Last-Event-Id` and `Binflux-Event-Count` headers are stable across replays, so receivers can deduplicate. `http.headers` adds fixed headers; `http.authorization_env` names an environment variable holding the `Authorization` value, so secrets stay out of the YAML file.

### stdout (`--sink stdout`)

JSON Lines on stdout; logs go to stderr, so stdout stays a clean data stream. Each transaction is written and flushed before its checkpoint is saved. A slow reader blocks binflux, which eventually blocks the bounded reader channel.

## Delivery guarantees and limits

- **At-least-once.** A transaction is buffered until its commit, delivered, and only then checkpointed. A crash, or a checkpoint write failure after the sink acknowledged, can replay a transaction; deduplicate by `event_id`. Kafka and the local checkpoint cannot share one atomic commit, so exactly-once is not claimed. The durable checkpoint is written every `checkpoint.flush_interval_ms` and on graceful shutdown, so a crash can replay up to one flush interval of acknowledged events, and can never skip an unacknowledged one. See [Delivery guarantees](docs/delivery-guarantees.md).
- **Retries.** By default a failed delivery stops binflux, with the checkpoint at the last acknowledged transaction. With `pipeline.delivery_retries: N` it instead restarts from that checkpoint in-process, with exponential backoff (`delivery_retry_initial_delay_ms` to `delivery_retry_max_delay_ms`), up to N consecutive failed sessions. Replaying from the checkpoint keeps per-partition order and may repeat transactions acknowledged after the failed one. See [Retry policy](docs/kafka-delivery.md#retry-policy).
- **Bounded memory.** Transaction buffering, source event count and queued source wire bytes are bounded. `max_event_bytes` rejects oversized individual events; `max_buffered_bytes` budgets queued binlog frames (a proxy for decoded memory, which also includes parser and Rust object overhead). A transaction over its event or byte limit stops binflux without checkpointing it.
- **Reconnects** start at the last durable position (or GTID set when enabled); partial in-memory transactions are discarded and replayed. GTID restart is opt-in; read [Phase 2 reliability](docs/phase2-reliability.md) before enabling it on an existing checkpoint.
- **One process per checkpoint.** On Unix, an advisory lock next to the checkpoint stops two binflux processes from sharing it; the OS releases it after a crash.
- **Schema changes.** Single-column `ALTER TABLE` add/drop/modify/change/rename is handled ([Schema evolution](docs/schema-evolution.md)); other DDL stops the stream. XA transactions, compressed `TRANSACTION_PAYLOAD_EVENT`s, partial JSON updates and unknown events also stop safely.

The MySQL protocol adapter is vendored under `vendor/mysql-binlog-connector-rust` with a local patch: upstream's rustls setup accepted any server certificate, and binflux's version validates against web roots or `source.tls_ca_cert`.

## Monitoring

Set `metrics.listen_address` (the example binds `127.0.0.1:9090`). The endpoint has no authentication: bind it to localhost or protect it with a trusted network boundary.

| Path | Answers |
|---|---|
| `/metrics` | Prometheus metrics: transactions and events delivered, source connection, queue depth, checkpoint position and time, schema versions, and sink metrics (`binflux_sink_ready`, `binflux_sink_in_flight_transactions`, `binflux_sink_ack_latency_seconds`, `binflux_sink_delivery_failures_total`, `binflux_sink_restarts_total`) |
| `/health` | 200 while the process is running (liveness) |
| `/ready` | 200 only while the binlog source is connected and the sink accepts deliveries; 503 before the first connection, after a delivery failure and during a retry backoff. The JSON body reports `source_connected`, `sink_ready`, `in_flight_transactions` and `seconds_since_checkpoint` |

## Testing

```sh
cargo test                                  # 27 unit tests, a few seconds
./scripts/test-mysql-reliability.sh         # real MySQL: crashes, reconnects, rotation, DDL, replay
./scripts/test-kafka-failures.sh            # real Redpanda: partial failures, broker outage, retries
```

The integration suites need Docker and clean up after themselves. **[docs/testing.md](docs/testing.md)** is the full guide: what every suite proves, how long it takes, how to run against other MySQL versions, and what to do when something fails.

## Benchmarks

Measured with [cdc-bench](PERF.md): 100,000 row updates from 16 writers, 100 rows per transaction, Kafka `acks=all`, every engine on the same partitioning.

| | binflux | Maxwell 1.46 | Debezium 3.7.1 |
|---|---|---|---|
| Events/s, one partition (Maxwell's default) | 2,926 to 3,529 | 3,014 to 3,492 | not run |
| Events/s, partitioned by primary key | 2,301 to 2,432 | 2,043 to 2,097 | 1,912 to 1,921 |
| Typical latency (p50), by primary key | 0.69 to 0.75 s | 0.76 to 0.77 s | 1.26 to 1.30 s |
| Data sent for 100k changes | 62 MB (compact) | 42 MB | 333 MB |
| Memory in use | ~9.5 MB | ~250 MB | ~740 MB |

Binflux's own ceiling, draining a pre-built backlog: about 90,000 events/s to stdout and 18,000 events/s to Kafka on two CPU cores. [PERF.md](PERF.md) has every run, what each optimisation contributed, and the methodology.

## Documentation

| Document | Covers |
|---|---|
| [docs/testing.md](docs/testing.md) | Running every test suite, and troubleshooting |
| [docs/output-format.md](docs/output-format.md) | `full` and `compact` event formats, schema records |
| [docs/kafka-delivery.md](docs/kafka-delivery.md) | Kafka acknowledgement contract, retry policy, manual end-to-end test |
| [docs/delivery-guarantees.md](docs/delivery-guarantees.md) | At-least-once delivery and replay |
| [docs/checkpointing.md](docs/checkpointing.md) | Checkpoint file, GTID sets |
| [docs/schema-evolution.md](docs/schema-evolution.md) | Schema cache, fingerprints, supported DDL |
| [docs/phase2-reliability.md](docs/phase2-reliability.md) | GTID restart, reconnect retries |
| [docs/binlog-protocol.md](docs/binlog-protocol.md) | Binlog parsing, supported events and versions |
| [docs/maxwell-comparison.md](docs/maxwell-comparison.md) | What binflux adopted from Maxwell, and what is next |
| [docs/architecture-proposal.md](docs/architecture-proposal.md) | Original design |

## Release archives

`scripts/build-release.sh linux` builds a static `x86_64-unknown-linux-musl` binary in Docker (from any host); `scripts/build-release.sh native` builds for the local machine, for example macOS. Each writes `dist/binflux-<version>-<target>.tar.gz` (binary, README, LICENSE, example config) and a `.sha256` file.

## Contributing and license

See [CONTRIBUTING.md](CONTRIBUTING.md) for the development workflow and the correctness rules changes must keep. Before sending a change:

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
```

MIT licensed. See [LICENSE](LICENSE).
