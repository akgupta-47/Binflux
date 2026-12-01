# Performance log: binflux vs Maxwell (cdc-bench)

Case: `100000` row UPDATEs, `16` writer connections, `100` rows per transaction
(`./scripts/bench.sh ENGINE RUN_ID LABEL` in `~/homelab/cdc-bench`, which wraps
`run-case.sh`). Host: 8 threads, MySQL / Redpanda / engine each limited to 2 CPUs.
Raw logs are in `cdc-bench/results/<engine>-run-<id>.*`, one JSON line per run in
`cdc-bench/results/summary.jsonl`.

Notes on method

- Each run resets the engine's stored position first (binflux `checkpoint reset`,
  Maxwell `DROP DATABASE maxwell`), so no engine starts behind on another engine's writes.
- A thermal gate waits until the CPU package is at or below 60 °C before each run;
  start/end temperatures are in `summary.jsonl`.
- `events/s` is the consumer's first-to-last rate. It cannot exceed the writer's rate, so
  once an engine keeps up, **p50/p95 latency is the discriminating metric**.
- Writer rows/s is shown because a slow engine also slows the source (shared MySQL).
- Every configuration was run at least twice; both runs are listed.

## Summary

All runs: 100,000 row UPDATEs, 16 writers, 100 rows per transaction, Kafka `acks=all` for both engines.

| | events/s | p50 | p95 | payload |
|---|---:|---:|---:|---:|
| binflux at the start (`414d137`, runs 411/412) | 869 / 836 | 38.4 / 41.4 s | 58 / 64 s | 120 MB |
| binflux now, same partitioning as Maxwell (483/484/601/701/702) | 2,926–3,529 | 475–542 ms | 870–1,143 ms | 62 MB |
| Maxwell 1.46 default (403/404/406/407/602) | 3,014–3,492 | 474–546 ms | 958–1,272 ms | 42 MB |
| binflux, primary-key partitioning (471–475) | 2,301–2,432 | 718–749 ms | 1,215–1,320 ms | 62 MB |
| Maxwell, primary-key partitioning (408/409) | 2,043 / 2,097 | 761 / 769 ms | 1,292 / 1,275 ms | 42 MB |

When partitioned the same way, binflux matches Maxwell: the spreads overlap. With primary-key partitioning,
binflux is about 15% faster. In every binflux run the checkpoint advanced only after Kafka acknowledged the
transaction. Neither engine can exceed the writer's rate, and binflux now keeps up with it in every
configuration.

### What each change contributed

| Step | Commit | Effect | Kept |
|---|---|---|---|
| 1d timing metrics | `44bd3fd` | Showed 100,000 `information_schema` queries per 100,000 rows (~85 s of a 115 s run) | yes |
| 2.1 schema cache | `23071e7` | **p50 35 s → 0.95 s**, events/s 870 → 1,840; binflux now keeps up with the writer | yes |
| 2.2 compact output (opt-in) | `ad9a699` | **payload 120 → 62 MB**, p50 0.95 → 0.82 s, events/s 1,840 → 2,070 | yes |
| 2.3a serialize once | `adbf7cb` | none measurable (binflux used ~25% of a core) | reverted `80750ff` |
| 2.3b no `Map` per row | – | not attempted; 2.3a showed per-row CPU is not the limit | – |
| 2.4 Kafka lz4, 512 KiB batches | `8f07e8b` | events/s 2,070 → 2,370, p50 0.82 → 0.73 s, Redpanda disk writes 88 → 15 MB; linger 1 ms vs 5 ms no difference | yes (defaults unchanged) |
| 2.5 record-based in-flight limit | `6aee57d` | none measurable at 100-row or 1-row transactions | reverted `521f9bb` |
| 2.6 release profile (LTO fat, cgu 1, abort) | `05a22dc` | none measurable; image builds with `--release` | reverted `67bd180` |
| 7 rdkafka | – | not attempted: acks/compression no longer limit results | – |
| bench fairness: `partition_by: database` (config only) | – | events/s 2,370 → ~3,300, p50 0.73 → ~0.5 s | bench config |

### The remaining gap was the bench, not binflux

Maxwell's bench config does not set `producer_partition_by`, so Maxwell uses its default, `database`, and all
rows go to one partition. Binflux's bench config used `partition_by: primary_key`, which spreads rows over
12 partitions. Redpanda and MySQL share one disk (`sda`, ~27 ms per flush). Writing to 12 partition
segments slowed MySQL's binlog group-commit fsync: `LOCK_sync` waited 61 ms per group commit with binflux
vs 34 ms with Maxwell (performance_schema, runs 476/405). That in turn slowed the writer. Diagnostic run 463
(stdout sink, no Kafka) showed binflux keeping up with a 3,197 rows/s writer. With the same partitioning
(481–484), binflux matched Maxwell; with Maxwell switched to `primary_key` (408/409), Maxwell fell to
~2,070 events/s.

### Recommended bench configuration

`cdc-bench/config/binflux-compact-lz4-db.yaml`: `output.format: compact` (with `include_position: true`, for
parity with Maxwell's `output_binlog_position=true`), `kafka.compression: lz4`, `kafka.batch_max_bytes:
524288`, and `kafka.partition_by: database` to match Maxwell's default. Use `primary_key` on both engines
when per-row ordering across partitions is what you want to measure.

## Throughput ceiling

The bench numbers above are all limited by the writer and the disk: binflux keeps up with every writer
the bench can produce. To find binflux's own limit, `cdc-bench/scripts/ceiling.sh` first generates a
binlog backlog of 300,000 row updates with no CDC engine running. It then starts binflux at the beginning
of the backlog (`source.initial_file` / `initial_position`) and times the drain from the first delivered
event to the last. Nothing else writes during the drain. binflux is limited to 2 CPUs in the bench
compose file. Commit `107cf11`, compact output.

| Sink | Run | events/s | drain | binflux CPU |
|---|---:|---:|---:|---|
| stdout → /dev/null | 1001 | 87,162 | 3.4 s | ~1.6 cores |
| stdout → /dev/null | 1003 | 91,950 | 3.2 s | ~1.6 cores |
| Kafka, lz4, `primary_key` over 12 partitions | 1002 | 17,549 | 16.8 s | 1.7–2.0 cores (at its limit) |
| Kafka, lz4, `primary_key` over 12 partitions | 1004 | 18,917 | 15.6 s | 1.8–2.1 cores (at its limit) |

This is about 30x (stdout) and 6x (Kafka) the ~3,000 events/s the bench workload produces. At the Kafka
ceiling, binflux is CPU-bound, and each event costs about 5x more CPU than with stdout. The extra work is
per-record: building the primary-key JSON key, hashing it for the partition, building the header map,
and one produce future per record. That is the next optimization target if workloads ever approach
~18k events/s. 2.3a (serializing once) showed no gain only because the bench never came near this limit;
it is worth re-measuring with `ceiling.sh`.

## Debezium comparison

Debezium keys each message by primary key, so it is compared against binflux with `partition_by:
primary_key` (`config/binflux-compact-lz4.yaml`), interleaved. Debezium uses the bench's connector config
(`acks=all`, no compression, JSON converter with the schema embedded in every message).

Binflux delivers about 24% more events/s, roughly halves p50 latency, and sends about a fifth of the
bytes. Part of the payload gap comes from configuration: Debezium's default converter embeds a schema in
every message, and its compression is off. A Debezium config with lz4 and `schemas.enable=false` would be
the closest match to binflux's compact lz4 setup; it has not been run yet.

| | events/s | p50 | p95 | payload |
|---|---:|---:|---:|---:|
| binflux (802/804) | 2,347 / 2,402 | 716 / 691 ms | 1,414 / 1,267 ms | 62 MB |
| Debezium (805/806) | 1,912 / 1,921 | 1,301 / 1,256 ms | 1,848 / 2,584 ms | 333 MB |

Run 801 is invalid: an unrelated build container used 5–7 cores during it. Run 803 is invalid: Kafka
Connect was not reachable in time, so no measurement was taken. During 802, binflux's own reliability
suite was running; the effect was small (its MySQL used 28% CPU) and 802 matches 804.

## All runs

| Change | Run | events/s | p50 ms | p95 ms | payload bytes | writer rows/s | Notes |
|---|---:|---:|---:|---:|---:|---:|---|
| 1b Maxwell acks=all, no compression | 401 | 2,966 | 527 | 1,196 | 37,246,257 | 2,924 |  |
| 1b Maxwell acks=all, no compression | 402 | 3,094 | 524 | 1,169 | 41,643,718 | 3,054 |  |
| binflux baseline `414d137` | 411 | 869 | 38,409 | 58,436 | 119,750,258 | 1,760 |  |
| binflux baseline `414d137` | 412 | 836 | 41,379 | 64,278 | 119,852,790 | 1,772 |  |
| 1c binflux stdout → /dev/null (`44bd3fd`) | 423 | 838 | – | – | – | 2,991 | schema loads 100,000 (103 s), commit→ack p50 0.35 ms / p95 1.0 ms; drained 84 s after writer |
| 1c binflux stdout → /dev/null (`44bd3fd`) | 424 | 888 | – | – | – | 3,446 | schema loads 100,000 (98 s), commit→ack p50 0.35 ms / p95 1.0 ms; drained 83 s after writer |
| 1d timing metrics `44bd3fd` | 433 | 871 | 34,334 | 55,634 | 119,852,790 | 1,688 | schema loads 100,000 (86 s), commit→ack p50 7.68 ms / p95 12.3 ms |
| 1d timing metrics `44bd3fd` | 434 | 874 | 33,193 | 52,368 | 119,852,790 | 1,621 | schema loads 100,000 (84 s), commit→ack p50 7.68 ms / p95 13.3 ms |
| 2.1 schema cache `23071e7` (kept) | 442 | 1,856 | 931 | 1,662 | 119,852,790 | 1,848 | schema loads 1, commit→ack p50 13.3 ms / p95 66 ms |
| 2.1 schema cache `23071e7` (kept) | 443 | 1,821 | 968 | 1,483 | 119,852,790 | 1,814 | schema loads 1, commit→ack p50 15.4 ms / p95 295 ms |
| 2.2 compact output `ad9a699` (kept) | 451 | 2,040 | 849 | 1,231 | 61,663,895 | 2,029 | schema loads 1, commit→ack p50 12.3 ms / p95 66 ms |
| 2.2 compact output `ad9a699` (kept) | 452 | 2,093 | 790 | 1,352 | 61,740,971 | 2,079 | schema loads 1, commit→ack p50 15.4 ms / p95 360 ms |
| 2.2 compact `ad9a699` (cpu baseline; perturbed: overlapped a cargo test) | 453 | 1,902 | 899 | 1,417 | 61,863,895 | 1,904 | schema loads 1, commit→ack p50 14.3 ms / p95 360 ms |
| 2.3a serialize once `adbf7cb` (reverted in `80750ff`: no gain) | 461 | 1,869 | 916 | 1,505 | 61,863,895 | 1,868 | schema loads 1, commit→ack p50 15.4 ms / p95 393 ms |
| 2.3a serialize once `adbf7cb` (reverted in `80750ff`: no gain) | 462 | 1,903 | 939 | 1,545 | 61,863,895 | 1,896 | schema loads 1, commit→ack p50 13.3 ms / p95 295 ms |
| diag: stdout sink, compact `adbf7cb` (no Kafka) | 463 | 3,250 | – | – | – | 3,197 | schema loads 1, commit→ack p50 0.6 ms / p95 1 ms |
| Maxwell reference (with CPU/IO sampling) | 403 | 3,412 | 498 | 1,272 | 41,743,718 | 3,346 |  |
| 2.4 lz4, 512 KiB, linger 5 ms `8f07e8b` (kept) | 471 | 2,301 | 749 | 1,320 | 61,863,895 | 2,292 | schema loads 1, commit→ack p50 15.4 ms / p95 106 ms |
| 2.4 lz4, 512 KiB, linger 5 ms `8f07e8b` (kept) | 472 | 2,432 | 718 | 1,242 | 61,863,895 | 2,422 | schema loads 1, commit→ack p50 14.3 ms / p95 74 ms |
| 2.4 lz4, 512 KiB, linger 5 ms `8f07e8b` (kept) | 475 | 2,418 | 726 | 1,260 | 61,863,895 | 2,422 | schema loads 1, commit→ack p50 13.3 ms / p95 82 ms |
| 2.4 variant: linger 1 ms (no difference) | 473 | 2,362 | 736 | 1,215 | 61,863,895 | 2,352 | schema loads 1, commit→ack p50 10.2 ms / p95 57 ms |
| 2.4 variant: linger 1 ms (no difference) | 474 | 2,305 | 726 | 1,281 | 61,863,895 | 2,294 | schema loads 1, commit→ack p50 12.3 ms / p95 393 ms |
| diag: MySQL wait instruments on, binflux pk partitioning | 476 | 2,371 | 703 | 1,246 | 61,863,895 | 2,361 | schema loads 1, commit→ack p50 15.4 ms / p95 98 ms |
| diag: MySQL wait instruments on, Maxwell | 405 | 3,634 | 456 | 996 | 41,843,718 | 3,586 |  |
| fair: binflux partition_by database (instruments still on) | 481 | 3,537 | 481 | 977 | 61,863,895 | 3,513 | schema loads 1, commit→ack p50 12.3 ms / p95 31 ms |
| fair: binflux partition_by database (instruments still on) | 482 | 3,623 | 479 | 870 | 61,863,895 | 3,596 | schema loads 1, commit→ack p50 12.3 ms / p95 27 ms |
| fair: binflux partition_by database `8f07e8b` | 483 | 3,146 | 519 | 870 | 61,561,357 | 3,125 | schema loads 1, commit→ack p50 12.3 ms / p95 27 ms |
| fair: binflux partition_by database `8f07e8b` | 484 | 2,926 | 542 | 1,112 | 61,663,895 | 2,902 | schema loads 1, commit→ack p50 11.3 ms / p95 23 ms |
| Maxwell default (partition by database) | 406 | 3,113 | 546 | 984 | 41,643,718 | 3,074 |  |
| Maxwell default (partition by database) | 407 | 3,014 | 542 | 1,228 | 41,643,718 | 2,964 |  |
| Maxwell producer_partition_by=primary_key | 408 | 2,043 | 761 | 1,292 | 41,684,002 | 2,023 |  |
| Maxwell producer_partition_by=primary_key | 409 | 2,097 | 769 | 1,275 | 41,743,718 | 2,079 |  |
| 2.5 in-flight records `6aee57d` (reverted) | 491 | 3,341 | 488 | 1,080 | 61,863,895 | 3,318 | schema loads 1, commit→ack p50 12.3 ms / p95 37 ms |
| 2.5 in-flight records `6aee57d` (reverted) | 492 | 3,419 | 496 | 886 | 61,863,895 | 3,398 | schema loads 1, commit→ack p50 13.3 ms / p95 33 ms |
| 2.5 batch=1, 30k rows: old defaults 8/8 | 495 | 71 | 220 | 464 | 18,551,394 | 71 | schema loads 1, commit→ack p50 7.2 ms / p95 8 ms |
| 2.5 batch=1, 30k rows: old defaults 8/8 | 497 | 69 | 230 | 457 | 18,551,394 | 69 | schema loads 1, commit→ack p50 7.2 ms / p95 8 ms |
| 2.5 batch=1, 30k rows: 2.5 limits | 496 | 74 | 213 | 412 | 18,551,394 | 74 | schema loads 1, commit→ack p50 7.2 ms / p95 9 ms |
| 2.5 batch=1, 30k rows: 2.5 limits | 498 | 70 | 230 | 423 | 18,551,394 | 70 | schema loads 1, commit→ack p50 7.2 ms / p95 33 ms |
| user run: binflux `6aee57d` | 601 | 3,472 | 490 | 1,084 | 61,863,895 | 3,451 | schema loads 1, commit→ack p50 13.3 ms / p95 37 ms |
| user run: Maxwell default | 602 | 3,300 | 493 | 958 | 41,843,718 | 3,224 |  |
| 2.6 release profile `05a22dc` (reverted) | 701 | 3,529 | 475 | 1,143 | 61,863,895 | 3,509 | schema loads 1, commit→ack p50 12.3 ms / p95 37 ms |
| 2.6 release profile `05a22dc` (reverted) | 702 | 3,463 | 497 | 940 | 61,863,895 | 3,434 | schema loads 1, commit→ack p50 12.3 ms / p95 41 ms |
| vs Debezium: binflux pk partitioning, compact, lz4 `00c5893` | 802 | 2,347 | 716 | 1,414 | 61,863,895 | 2,332 | schema loads 1, commit→ack p50 11.3 ms / p95 33 ms |
| vs Debezium: binflux pk partitioning, compact, lz4 `00c5893` | 804 | 2,402 | 691 | 1,267 | 61,863,895 | 2,390 | schema loads 1, commit→ack p50 14.3 ms / p95 197 ms |
| Debezium 3.7.1 bench config (acks=all, no compression, JSON with schemas) | 805 | 1,912 | 1,301 | 1,848 | 333,052,790 | 1,902 |  |
| Debezium 3.7.1 bench config (acks=all, no compression, JSON with schemas) | 806 | 1,920 | 1,256 | 2,584 | 333,052,790 | 1,904 |  |

Notes:

- Run 441 (2.1) is invalid. MySQL had been stopped and was started as a binflux dependency during setup.
  It has been moved to `results/invalid/`; `bench.sh` now brings MySQL up first.
- Runs 421/422/431/432 are invalid. They were built from an uncommitted working tree and have been moved
  to `results/invalid/`; `bench.sh` now builds only committed code.
- Run 453 is perturbed: a `cargo test` container ran during it.
- Runs 476/405/481/482 ran with performance_schema wait instruments enabled, which slows MySQL. Compare
  them only with each other.
