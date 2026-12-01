# Output formats

`output.format` selects the row envelope. Both formats use the same delivery path, so every record is
acknowledged before the checkpoint passes it.

## `full` (default)

The default envelope. It is unchanged from earlier releases. Every row event contains `event_id`, `source`,
`operation`, `timestamp_unix_seconds`, `transaction_id`, `schema_version`, the full `schema` column array,
`position` (`binlog_file`, `binlog_position`), `row_ordinal`, `before`, and `after`. UPDATE events carry the
complete `before` image.

## `compact` (opt-in)

```yaml
output:
  format: compact
  include_position: false        # default for compact; set true to keep `position`
  schema_topic: binflux.schemas  # Kafka topic for schema records
```

Compact rows differ from `full` rows in three ways:

- **No per-row `schema`.** Rows keep `schema_version`. The column metadata for each version is sent as a
  schema record:

  ```json
  {"record_type":"schema","schema_version":"sha256:…","database":"shop","table":"orders","schema":[…]}
  ```

  On Kafka, schema records go to `output.schema_topic`, keyed by `schema_version`. A topic with
  `cleanup.policy=compact` keeps one record per version. The topic must exist before Binflux starts. On
  stdout, the schema record is written as its own line immediately before the first row that uses it.
  Tell lines apart by `record_type`.
- **UPDATE `before` contains only changed columns**, meaning the columns whose value differs from `after`
  or is missing from it. `after` is still the complete row image, and DELETE `before` is still the
  complete row.
- **`position` is omitted** unless `include_position: true`. `event_id` still encodes the binlog file and
  position, so deduplication by `event_id` works as before.

A schema record is delivered with the first transaction that uses its version, so the checkpoint never
passes a row whose schema has not been acknowledged. Binflux sends each version once per process run.
It sends the record again after a restart, a source reconnect, any DDL, or a `ROLLBACK`. Consumers
should therefore treat schema records as idempotent upserts keyed by `schema_version`. On Kafka, the
schema record and the rows travel on different topics, so a consumer can read a row before its schema
record. Such a consumer should look up `schema_version` in the schema topic, waiting for it to appear
if needed.

Kafka record keys and `kafka.partition_by: primary_key` work the same in both formats. Binflux derives
them from the column metadata before serialization.
