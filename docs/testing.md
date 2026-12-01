# Testing binflux

Binflux has two layers of tests:

- **Unit tests** (`cargo test`): fast, no Docker. They cover decoding, filters, checkpoint ordering, acknowledgement handling, the HTTP sink and the health endpoints.
- **Integration suites** (`scripts/test-*.sh`): each starts real servers in Docker (MySQL, and Redpanda where needed), drives real binlog traffic through a real binflux binary, checks the results, and removes everything again.

Run the unit tests on every change. Run the integration suites that match what you touched (see [Which suites to run](#which-suites-to-run)), and all of them before a release.

## Prerequisites

| Tool | Why | Check |
|---|---|---|
| Rust, stable, edition 2024 | builds binflux | `cargo --version` |
| Docker with Compose v2 | runs MySQL and Redpanda | `docker compose version` |
| `python3` | the suites use it to check JSON output and pick free ports | `python3 --version` |
| `curl`, `bash` | health checks and the scripts themselves | already on macOS and Linux |

On a Mac, Docker Desktop with at least 4 GB of memory is enough. The images (MySQL, Redpanda) have Apple Silicon builds.

Every integration suite builds `target/debug/binflux` itself (`cargo build`) and deletes its containers and volumes on exit. All except `test-mysql-integration.sh` use their own Compose project name and random free ports. They do not touch a MySQL you run yourself, and several can run one after another without cleanup. Running two at once works but makes them slower.

## Unit tests

```sh
cargo test
```

Expect `test result: ok. 27 passed`. The first build takes a few minutes; after that the tests run in about a second.

Also run the same checks CI-style reviewers will:

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
```

No Rust installed on the machine (for example a server)? Run the tests in the official Rust image:

```sh
docker run --rm -v "$PWD":/src -w /src rust:1-bookworm cargo test
```

## Integration suites

| Script | Proves | Needs | Time |
|---|---|---|---|
| `scripts/test-mysql-reliability.sh` | Commit boundaries, multi-row and large transactions, NULL/DECIMAL/JSON/blob decoding, single-column `ALTER TABLE`, GTID restart, binlog rotation, MySQL restart and reconnect, crash recovery, stable `event_id` on replay, a failing sink never advances the checkpoint, graceful shutdown, metrics | MySQL | ~4 min |
| `scripts/test-kafka-failures.sh` | Hash-partitioned delivery over 6 partitions; a transaction whose produce fails on one topic (no checkpoint, full delivery after the fix); a broker outage (fails within `message_timeout_ms`, no checkpoint, no loss after restart); the same outage with `pipeline.delivery_retries` (restarts on its own, `/ready` goes 503 and back to 200) | MySQL, Redpanda | ~5 min |
| `scripts/test-filters.sh` | `include_tables`, `exclude_tables` and `exclude_columns` against a real binlog; primary keys kept even when a pattern names them | MySQL | ~2 min |
| `scripts/test-http-sink.sh` | NDJSON POST per transaction with the auth header; a receiver that answers 503 twice; retry from the checkpoint; every row delivered | MySQL, a small Python HTTP server | ~2 min |
| `scripts/test-mysql-versions.sh` | Runs the reliability suite once per MySQL image (default `mysql:8.0 mysql:8.4 mysql:9`); pass your own list as arguments | MySQL images | ~4 min per image |
| `scripts/test-mysql-integration.sh` | The original smoke test: INSERT/UPDATE/DELETE delivery and file/position restart | MySQL | ~2 min |

Run one:

```sh
./scripts/test-kafka-failures.sh
```

Each prints its progress and ends with a line containing `passed`, for example:

```
ok 1: 200 rows over 6 partitions, checkpoint advanced, /health and /ready 200
ok 2: partial cross-topic failure stopped without checkpointing; restart delivered both rows
ok 3: broker outage stopped without checkpointing; restart delivered all rows
ok 4: with delivery_retries binflux restarted 4 time(s) on its own and delivered every row; /ready was 503 during the outage and 200 after
Kafka failure coverage passed (multi-partition delivery, partial cross-topic failure, broker outage, delivery retries)
```

A non-zero exit status means a failure; the line just before it says which check failed.

Run everything, in order:

```sh
cargo test && \
./scripts/test-mysql-reliability.sh && \
./scripts/test-kafka-failures.sh && \
./scripts/test-filters.sh && \
./scripts/test-http-sink.sh
```

Other MySQL versions:

```sh
./scripts/test-mysql-versions.sh                       # 8.0, 8.4 and 9
./scripts/test-mysql-versions.sh mysql:8.0.40          # any mysql image
BINFLUX_MYSQL_IMAGE=mysql:9 ./scripts/test-filters.sh  # any suite against one version
```

> **Careful with `test-mysql-integration.sh`.** Unlike the others, it uses the repository's default Compose project and port 3306, and on exit it runs `docker compose down --volumes` and deletes `data/checkpoint.json`. That is the same MySQL and checkpoint the README quick start uses, so finish or tear down the quick start before running it.

## Which suites to run

| You changed | Run |
|---|---|
| Decoding, transactions, checkpointing, reconnects, GTID | `cargo test`, `test-mysql-reliability.sh` |
| The Kafka sink, acknowledgements, retries, `/ready` | `cargo test`, `test-kafka-failures.sh` |
| Filters or the output format | `cargo test`, `test-filters.sh`, `test-mysql-reliability.sh` |
| The HTTP sink | `cargo test`, `test-http-sink.sh` |
| Anything touching MySQL compatibility | `test-mysql-versions.sh` |
| Docs only | nothing |

## When something fails

- **Artifacts are kept.** A failed suite prints `... artifacts preserved at /tmp/binflux-<suite>.XXXXXX`. That folder has the generated config, the checkpoint, binflux's log (JSON lines on stderr) and the captured output. Start with binflux's log: errors are logged with their full cause.
- **A rare timing flake.** In `test-mysql-reliability.sh`, the check right after binlog rotation compares the checkpoint file to the new binlog name immediately after the event appears on stdout. The checkpoint is written just after the acknowledgement, so very occasionally it reads the old name. If only that step fails, run the suite again before treating it as a real failure.
- **Leftover containers** (for example after pressing Ctrl+C twice). List and remove them:

  ```sh
  docker compose ls -a | grep binflux-
  docker compose -p <name> down --volumes --remove-orphans
  ```

- **Port 3306 in use** only matters for the README quick start and `test-mysql-integration.sh`; set `BINFLUX_MYSQL_PORT=13306` (and `source.port` in your config). The other suites pick free ports themselves.
- **Slow first run.** The first run builds the MySQL test image and pulls Redpanda; later runs reuse them.
- **Docker out of memory on a Mac.** Raise Docker Desktop's memory to 4 GB or more; Redpanda alone is given 1 GB.

## Testing by hand

To watch binflux work, follow the README's [Quick start](../README.md#quick-start-5-minutes), which streams changes from the bundled MySQL to your terminal. For Kafka end to end by hand, see [Kafka delivery](kafka-delivery.md#manual-end-to-end-check).

## Benchmarks

Performance is measured outside this repository with a separate Docker Compose harness (cdc-bench) that runs binflux, Maxwell and Debezium against the same MySQL and Redpanda. [PERF.md](../PERF.md) has the method, every result, and the scripts involved.
