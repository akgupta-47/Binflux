use crate::{
    checkpoint::{self, Checkpoint},
    checkpoint_lock::CheckpointLock,
    config::Config,
    event::{
        self, CdcEvent, ColumnSchema, EventPosition, EventSchema, Operation, SchemaRecord,
        SourceIdentity,
    },
    filter::Filters,
    metrics::Metrics,
    sink::{Sink, http::HttpSink, kafka::KafkaSink, stdout::StdoutSink},
    source::{self, SharedCheckpoint, SourceMessage},
};
use anyhow::{Context, Result, bail};
use mysql_async::{Pool, prelude::*};
use mysql_binlog_connector_rust::command::gtid_set::GtidSet;
use mysql_binlog_connector_rust::event::{
    event_data::EventData, event_header::EventHeader, table_map_event::TableMapEvent,
};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, task::JoinSet};
use tracing::{debug, info, warn};

struct Transaction {
    active: bool,
    gtid: Option<String>,
    gtid_set: Option<String>,
    events: Vec<CdcEvent>,
    /// Schema records (compact output) first referenced by this transaction.
    schemas: Vec<SchemaRecord>,
    bytes: usize,
}

struct PendingDelivery {
    sequence: usize,
    checkpoint: Checkpoint,
    event_count: usize,
    acknowledged: bool,
    committed_at: Instant,
}
impl Transaction {
    fn new() -> Self {
        Self {
            active: false,
            gtid: None,
            gtid_set: None,
            events: Vec::new(),
            schemas: Vec::new(),
            bytes: 0,
        }
    }
    fn begin(&mut self, gtid: Option<String>, mut gtid_set: Option<String>) -> Result<()> {
        if self.active {
            bail!("new transaction boundary arrived before the previous transaction committed");
        }
        self.active = true;
        if let Some(id) = &gtid {
            let mut set = GtidSet::new(gtid_set.as_deref().unwrap_or_default())?;
            set.add(id)?;
            gtid_set = Some(set.to_string());
        }
        self.gtid = gtid;
        self.gtid_set = gtid_set;
        Ok(())
    }
    fn clear(&mut self) {
        *self = Self::new();
    }
}

struct CheckpointWriter {
    path: PathBuf,
    flush_interval: Duration,
    last_flush: Instant,
    latest: Option<Checkpoint>,
    dirty: bool,
}

impl CheckpointWriter {
    fn new(path: PathBuf, initial: Option<Checkpoint>, flush_interval: Duration) -> Self {
        Self {
            path,
            flush_interval,
            last_flush: Instant::now(),
            latest: initial,
            dirty: false,
        }
    }

    fn advance(
        &mut self,
        checkpoint: Checkpoint,
        shared: &SharedCheckpoint,
        metrics: &Metrics,
        force: bool,
    ) -> Result<()> {
        *shared.lock().unwrap_or_else(|p| p.into_inner()) = Some(checkpoint.clone());
        self.latest = Some(checkpoint);
        self.dirty = true;
        if force || self.last_flush.elapsed() >= self.flush_interval {
            self.flush(metrics)?;
        }
        Ok(())
    }

    fn flush_if_due(&mut self, metrics: &Metrics) -> Result<()> {
        if self.dirty && self.last_flush.elapsed() >= self.flush_interval {
            self.flush(metrics)?;
        }
        Ok(())
    }

    fn flush(&mut self, metrics: &Metrics) -> Result<()> {
        if !self.dirty {
            return Ok(());
        }
        let checkpoint = self
            .latest
            .as_ref()
            .context("no checkpoint is available to persist")?;
        checkpoint::persist(&self.path, checkpoint)?;
        metrics.checkpoint_position(checkpoint.binlog_position);
        self.last_flush = Instant::now();
        self.dirty = false;
        Ok(())
    }
}

/// Column metadata keyed by (database, table). TABLE_MAP events arrive before
/// every row event, so without this cache each row statement costs an
/// information_schema round trip. Entries are invalidated on DDL and when the
/// source reconnects. An entry is reused only while the TABLE_MAP's column
/// types, metadata and nullability match the ones it was loaded for, so a
/// schema change that DDL detection missed still forces a reload.
#[derive(Default)]
struct SchemaCache {
    filters: Filters,
    tables: HashMap<(String, String), CachedSchema>,
    /// Schema versions already handed to the sink in compact output (this run).
    published: HashSet<String>,
}

struct CachedSchema {
    column_types: Vec<u8>,
    column_metas: Vec<u16>,
    null_bits: Vec<bool>,
    schema: TableSchema,
}

/// A table's decoded columns plus what is emitted after `exclude_columns`.
#[derive(Clone)]
struct TableSchema {
    /// Every column, in binlog order: used to decode row images.
    columns: Arc<Vec<ColumnSchema>>,
    /// Emitted columns: embedded in rows, sent as schema records, used for keys.
    output: Arc<Vec<ColumnSchema>>,
    /// Per-column emit flags; `None` when every column is emitted.
    mask: Option<Arc<Vec<bool>>>,
    version: String,
}

impl CachedSchema {
    fn matches(&self, map: &TableMapEvent) -> bool {
        self.column_types == map.column_types
            && self.column_metas == map.column_metas
            && self.null_bits == map.null_bits
    }
}

impl SchemaCache {
    fn clear(&mut self) {
        self.tables.clear();
        self.published.clear();
    }

    /// In compact output, attach the table's schema record to the transaction
    /// that first uses this version, so it is delivered (and acknowledged)
    /// before the checkpoint can pass any row that refers to it.
    fn note_use(
        &mut self,
        config: &Config,
        tx: &mut Transaction,
        table: &ResolvedTable,
        columns: &Arc<Vec<ColumnSchema>>,
    ) -> Result<()> {
        if !config.output.compact() {
            return Ok(());
        }
        let version = table
            .schema_version
            .as_ref()
            .context("included table has no schema version")?;
        if self.published.insert(version.clone()) {
            tx.schemas.push(SchemaRecord {
                record_type: "schema".into(),
                schema_version: version.clone(),
                database: table.database.clone(),
                table: table.table.clone(),
                schema: columns.as_ref().clone(),
            });
        }
        Ok(())
    }

    async fn resolve(
        &mut self,
        pool: &Pool,
        map: &TableMapEvent,
        metrics: &Metrics,
    ) -> Result<TableSchema> {
        let key = (map.database_name.clone(), map.table_name.clone());
        if let Some(cached) = self.tables.get(&key)
            && cached.matches(map)
        {
            return Ok(cached.schema.clone());
        }
        metrics.schema_version_seen();
        let started = Instant::now();
        let (columns, version) = load_schema(pool, map).await?;
        metrics.schema_load(started.elapsed());
        let selection = self
            .filters
            .select_columns(&map.database_name, &map.table_name, &columns);
        if !selection.kept_primary_keys.is_empty() {
            warn!(
                database = %map.database_name,
                table = %map.table_name,
                columns = ?selection.kept_primary_keys,
                "source.exclude_columns matches primary-key columns; they are kept"
            );
        }
        let output = match &selection.mask {
            Some(mask) => Arc::new(
                columns
                    .iter()
                    .zip(mask)
                    .filter(|(_, keep)| **keep)
                    .map(|(c, _)| c.clone())
                    .collect(),
            ),
            None => Arc::new(columns.clone()),
        };
        let schema = TableSchema {
            columns: Arc::new(columns),
            output,
            mask: selection.mask.map(Arc::new),
            version,
        };
        self.tables.insert(
            key,
            CachedSchema {
                column_types: map.column_types.clone(),
                column_metas: map.column_metas.clone(),
                null_bits: map.null_bits.clone(),
                schema: schema.clone(),
            },
        );
        Ok(schema)
    }
}

#[derive(Clone)]
struct ResolvedTable {
    database: String,
    table: String,
    columns: Option<Arc<Vec<ColumnSchema>>>,
    output: Option<Arc<Vec<ColumnSchema>>>,
    mask: Option<Arc<Vec<bool>>>,
    schema_version: Option<String>,
}

impl ResolvedTable {
    /// The binlog's present-column bitmap with excluded columns cleared.
    fn emitted<'a>(&self, included: &'a [bool]) -> std::borrow::Cow<'a, [bool]> {
        match &self.mask {
            Some(mask) => included
                .iter()
                .zip(mask.iter())
                .map(|(a, b)| *a && *b)
                .collect(),
            None => std::borrow::Cow::Borrowed(included),
        }
    }

    fn output(&self) -> Result<&Arc<Vec<ColumnSchema>>> {
        self.output
            .as_ref()
            .context("included table has no output schema")
    }
}

/// Marks a failed sink delivery, the only error that `pipeline.delivery_retries`
/// restarts from the checkpoint. Its text is the error's top-level message.
#[derive(Debug)]
struct DeliveryFailed;

impl std::fmt::Display for DeliveryFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("transaction delivery failed")
    }
}

pub async fn run(config: Config, sink_kind: crate::cli::SinkKind) -> Result<()> {
    let path = Path::new(&config.checkpoint.path).to_path_buf();
    let _checkpoint_lock = CheckpointLock::acquire(&path)?;
    let metrics = Arc::new(Metrics::default());
    let _metrics_server = if let Some(address) = config.metrics.listen_address.clone() {
        Some(metrics.clone().serve(address).await?)
    } else {
        None
    };
    let initial_delay = Duration::from_millis(config.pipeline.delivery_retry_initial_delay_ms);
    let max_delay = Duration::from_millis(config.pipeline.delivery_retry_max_delay_ms);
    let mut delay = initial_delay;
    let mut attempts = 0u32;
    loop {
        let delivered_before = metrics.transactions_delivered();
        let result = session(&config, sink_kind, &path, &metrics).await;
        // Between sessions nothing is connected; /ready reports that.
        metrics.connected(false);
        metrics.sink_ready(false);
        metrics.in_flight(0);
        let error = match result {
            Ok(()) => return Ok(()),
            Err(error) => error,
        };
        if error.downcast_ref::<DeliveryFailed>().is_none() {
            return Err(error);
        }
        // A session that delivered anything made progress: start counting again.
        if metrics.transactions_delivered() > delivered_before {
            attempts = 0;
            delay = initial_delay;
        }
        if attempts >= config.pipeline.delivery_retries {
            return Err(error);
        }
        attempts += 1;
        metrics.sink_restarted();
        warn!(
            error = %format!("{error:#}"),
            attempt = attempts,
            max_attempts = config.pipeline.delivery_retries,
            delay_ms = delay.as_millis() as u64,
            "delivery failed; restarting from the last acknowledged checkpoint"
        );
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = shutdown_signal() => {
                info!("shutdown requested during delivery retry backoff");
                return Ok(());
            }
        }
        delay = (delay * 2).min(max_delay);
    }
}

/// One source-to-sink session: reads from the durable checkpoint, delivers,
/// and returns on shutdown or the first error. Delivery failures leave the
/// checkpoint at the last acknowledged transaction, so a new session replays
/// everything after it in source order.
async fn session(
    config: &Config,
    sink_kind: crate::cli::SinkKind,
    path: &Path,
    metrics: &Arc<Metrics>,
) -> Result<()> {
    let config = config.clone();
    let path = path.to_path_buf();
    let metrics = metrics.clone();
    let pool = source::query_pool(&config)?;
    let initial_checkpoint = checkpoint::load(&path)?;
    let initial_gtid_set = if config.source.gtid_restart {
        match &initial_checkpoint {
            Some(cp) => Some(cp.gtid_set.clone().context(
                "this checkpoint has no full GTID set; keep source.gtid_restart=false to resume it, or reset the checkpoint to start at the current binlog end",
            )?),
            None => Some(source::gtid_executed(&pool).await?),
        }
    } else {
        None
    };
    let shared: SharedCheckpoint = Arc::new(Mutex::new(initial_checkpoint.clone()));
    let mut checkpoint_writer = CheckpointWriter::new(
        path,
        initial_checkpoint.clone(),
        Duration::from_millis(config.checkpoint.flush_interval_ms),
    );
    let (tx, mut rx) = mpsc::channel(config.pipeline.channel_capacity);
    let mut transaction = Transaction::new();
    let mut table_maps: HashMap<u64, ResolvedTable> = HashMap::new();
    let mut schema_cache = SchemaCache {
        filters: Filters::new(&config.source)?,
        ..SchemaCache::default()
    };
    let mut current_file = initial_checkpoint.as_ref().map(|c| c.binlog_file.clone());
    let sink: Arc<dyn Sink> = match sink_kind {
        // An unreachable broker is a delivery failure too, so it is retried.
        crate::cli::SinkKind::Kafka => Arc::new(
            KafkaSink::new(&config.kafka, &config.output.schema_topic)
                .await
                .context(DeliveryFailed)?,
        ),
        crate::cli::SinkKind::Http => {
            if config.http.url.is_empty() {
                bail!("--sink http requires http.url");
            }
            Arc::new(HttpSink::new(&config.http)?)
        }
        crate::cli::SinkKind::Stdout => Arc::new(StdoutSink::new(io::stdout())),
    };
    metrics.sink_ready(true);
    let _reader = source::spawn(
        config.clone(),
        shared.clone(),
        initial_gtid_set.clone(),
        metrics.clone(),
        tx,
    )?;
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    let mut checkpoint_tick = tokio::time::interval(checkpoint_writer.flush_interval);
    checkpoint_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut perf_tick = tokio::time::interval(PERF_LOG_INTERVAL);
    perf_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_perf_deliveries = 0u64;
    let mut delivery_tasks: JoinSet<Result<(usize, usize)>> = JoinSet::new();
    let mut pending_deliveries = VecDeque::new();
    let mut next_delivery_sequence = 0usize;
    let mut planned_checkpoint = initial_checkpoint;
    let max_in_flight_transactions = if matches!(sink_kind, crate::cli::SinkKind::Kafka) {
        config.pipeline.max_in_flight_transactions
    } else {
        1
    };

    loop {
        tokio::select! {
            _ = &mut shutdown => {
                info!("shutdown requested; only committed transactions are retained");
                drain_deliveries(&mut delivery_tasks, &mut pending_deliveries, &mut checkpoint_writer, &shared, &metrics).await?;
                sink.close().await?;
                checkpoint_writer.flush(&metrics)?;
                break;
            }
            _ = checkpoint_tick.tick() => {
                checkpoint_writer.flush_if_due(&metrics)?;
            }
            _ = perf_tick.tick() => {
                log_perf_summary(&metrics, &mut last_perf_deliveries, false);
            }
            result = delivery_tasks.join_next(), if !delivery_tasks.is_empty() => {
                apply_delivery_result(result, &mut pending_deliveries, &mut checkpoint_writer, &shared, &metrics)?;
            }
            message = rx.recv(), if pending_deliveries.len() < max_in_flight_transactions => {
                let Some(message) = message else { break; };
                match message {
                    SourceMessage::Started { file, position } => {
                        metrics.connected(true);
                        current_file = if file.is_empty() {
                            None
                        } else {
                            Some(file.clone())
                        };
                        transaction.clear();
                        table_maps.clear();
                        schema_cache.clear();
                        let has_checkpoint = shared.lock().unwrap_or_else(|p| p.into_inner()).is_some();
                        if !has_checkpoint && !file.is_empty() {
                            let baseline = Checkpoint { binlog_file: file, binlog_position: position.max(4), gtid: None, gtid_set: initial_gtid_set.clone() };
                            checkpoint_writer.advance(baseline.clone(), &shared, &metrics, true)?;
                            planned_checkpoint = Some(baseline);
                        }
                    }
                    SourceMessage::Disconnected(reason) => {
                        drain_deliveries(&mut delivery_tasks, &mut pending_deliveries, &mut checkpoint_writer, &shared, &metrics).await?;
                        planned_checkpoint = shared.lock().unwrap_or_else(|p| p.into_inner()).clone();
                        metrics.connected(false);
                        warn!(%reason, "source disconnected; dropping the uncommitted transaction buffer");
                        transaction.clear();
                        table_maps.clear();
                        schema_cache.clear();
                    }
                    SourceMessage::Fatal(reason) => bail!("source adapter stopped safely: {reason}"),
                    SourceMessage::Event { header, data, _budget } => {
                        if matches!(data.as_ref(), EventData::Rotate(_)) {
                            drain_deliveries(&mut delivery_tasks, &mut pending_deliveries, &mut checkpoint_writer, &shared, &metrics).await?;
                            planned_checkpoint = shared.lock().unwrap_or_else(|p| p.into_inner()).clone();
                        }
                        metrics.queue_depth(rx.len());
                        process_event(&config, &pool, &mut checkpoint_writer, &shared, &sink, &mut transaction,
                            &mut table_maps, &mut schema_cache, &mut current_file, &initial_gtid_set, &mut planned_checkpoint,
                            &mut delivery_tasks, &mut pending_deliveries, &mut next_delivery_sequence,
                            &metrics, header, *data).await?;
                        metrics.queue_depth(rx.len());
                        drop(_budget);
                    }
                }
            }
        }
        metrics.in_flight(pending_deliveries.len());
    }
    drain_deliveries(
        &mut delivery_tasks,
        &mut pending_deliveries,
        &mut checkpoint_writer,
        &shared,
        &metrics,
    )
    .await?;
    checkpoint_writer.flush(&metrics)?;
    log_perf_summary(&metrics, &mut last_perf_deliveries, true);
    pool.disconnect()
        .await
        .context("closing schema lookup pool")?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn process_event(
    config: &Config,
    pool: &Pool,
    checkpoint_writer: &mut CheckpointWriter,
    shared: &SharedCheckpoint,
    sink: &Arc<dyn Sink>,
    transaction: &mut Transaction,
    table_maps: &mut HashMap<u64, ResolvedTable>,
    schema_cache: &mut SchemaCache,
    current_file: &mut Option<String>,
    initial_gtid_set: &Option<String>,
    planned_checkpoint: &mut Option<Checkpoint>,
    delivery_tasks: &mut JoinSet<Result<(usize, usize)>>,
    pending_deliveries: &mut VecDeque<PendingDelivery>,
    next_delivery_sequence: &mut usize,
    metrics: &Metrics,
    header: EventHeader,
    data: EventData,
) -> Result<()> {
    debug!(event_type = header.event_type, "processing binlog event");
    let event_pos = || -> Result<EventPosition> {
        Ok(EventPosition {
            binlog_file: current_file.clone().context("binlog filename is unknown")?,
            binlog_position: header.next_event_position,
        })
    };
    match data {
        EventData::Stop
        | EventData::FormatDescription(_)
        | EventData::PreviousGtids(_)
        | EventData::HeartBeat
        | EventData::RowsQuery(_) => {}
        EventData::Rotate(rotate) => {
            if transaction.active {
                bail!("binlog rotated inside an uncommitted transaction");
            }
            let pos = u32::try_from(rotate.binlog_position)
                .context("rotated binlog position exceeds supported range")?;
            *current_file = Some(rotate.binlog_filename);
            let previous = shared.lock().unwrap_or_else(|p| p.into_inner()).clone();
            if previous.as_ref().is_some_and(|cp| {
                cp.binlog_file == current_file.clone().unwrap() && pos < cp.binlog_position
            }) {
                return Ok(());
            }
            let cp = Checkpoint {
                binlog_file: current_file.clone().unwrap(),
                binlog_position: pos,
                gtid: previous.as_ref().and_then(|cp| cp.gtid.clone()),
                gtid_set: previous
                    .as_ref()
                    .and_then(|cp| cp.gtid_set.clone())
                    .or_else(|| initial_gtid_set.clone()),
            };
            checkpoint_writer.advance(cp.clone(), shared, metrics, false)?;
            *planned_checkpoint = Some(cp);
        }
        EventData::Gtid(gtid) => {
            let prior_set = if config.source.gtid_restart {
                planned_checkpoint
                    .as_ref()
                    .and_then(|cp| cp.gtid_set.clone())
                    .or_else(|| initial_gtid_set.clone())
            } else {
                None
            };
            transaction.begin(Some(gtid.gtid), prior_set)?;
        }
        EventData::Query(query) => {
            let sql = query
                .query
                .trim()
                .trim_end_matches(';')
                .trim()
                .to_ascii_lowercase();
            if sql == "begin" || sql.starts_with("begin ") || sql == "start transaction" {
                if !transaction.active {
                    let prior_set = if config.source.gtid_restart {
                        planned_checkpoint
                            .as_ref()
                            .and_then(|cp| cp.gtid_set.clone())
                            .or_else(|| initial_gtid_set.clone())
                    } else {
                        None
                    };
                    transaction.begin(None, prior_set)?;
                }
            } else if sql == "commit" {
                if !transaction.active {
                    bail!("COMMIT query received without an active transaction");
                }
                commit(
                    sink,
                    transaction,
                    planned_checkpoint,
                    delivery_tasks,
                    pending_deliveries,
                    next_delivery_sequence,
                    &header,
                    current_file,
                    None,
                )
                .await?;
            } else if is_ddl(&sql) {
                let included = config.source.include_databases.is_empty()
                    || query.schema.is_empty()
                    || config
                        .source
                        .include_databases
                        .iter()
                        .any(|db| db == &query.schema);
                if included && !is_supported_column_ddl(&sql) {
                    bail!(
                        "unsupported DDL affecting database {}; only single-column ALTER TABLE ADD/DROP/MODIFY/CHANGE/RENAME is currently supported",
                        query.schema
                    );
                }
                if transaction.active && !transaction.events.is_empty() {
                    bail!(
                        "DDL appeared inside a transaction containing row changes; refusing to checkpoint partial work"
                    );
                }
                if !transaction.active {
                    let prior_set = if config.source.gtid_restart {
                        planned_checkpoint
                            .as_ref()
                            .and_then(|cp| cp.gtid_set.clone())
                    } else {
                        None
                    };
                    transaction.begin(None, prior_set)?;
                }
                commit(
                    sink,
                    transaction,
                    planned_checkpoint,
                    delivery_tasks,
                    pending_deliveries,
                    next_delivery_sequence,
                    &header,
                    current_file,
                    transaction.gtid.clone(),
                )
                .await?;
                // Force a fresh TABLE_MAP lookup after schema-changing DDL.
                table_maps.clear();
                schema_cache.clear();
            } else if sql == "rollback" {
                transaction.clear();
                // Any schema record attached to the discarded transaction was never sent.
                schema_cache.clear();
            }
        }
        EventData::TableMap(map) => {
            let included = schema_cache
                .filters
                .table_included(&map.database_name, &map.table_name);
            let (columns, output, mask, schema_version) = if included {
                let schema = schema_cache.resolve(pool, &map, metrics).await?;
                (
                    Some(schema.columns),
                    Some(schema.output),
                    schema.mask,
                    Some(schema.version),
                )
            } else {
                (None, None, None, None)
            };
            if let Some(cols) = &columns
                && cols.len() != map.column_types.len()
            {
                bail!(
                    "schema width mismatch for {}.{} (metadata {}, binlog {})",
                    map.database_name,
                    map.table_name,
                    cols.len(),
                    map.column_types.len()
                );
            }
            table_maps.insert(
                map.table_id,
                ResolvedTable {
                    database: map.database_name,
                    table: map.table_name,
                    columns,
                    output,
                    mask,
                    schema_version,
                },
            );
        }
        EventData::WriteRows(rows) => {
            require_transaction(transaction)?;
            let table = table_maps
                .get(&rows.table_id)
                .context("row event has no preceding table-map metadata")?;
            if let Some(schema) = &table.columns {
                for (row_ordinal, row) in rows.rows.into_iter().enumerate() {
                    let after = event::row(
                        &row.column_values,
                        &table.emitted(&rows.included_columns),
                        schema,
                    )?;
                    let position = event_pos()?;
                    schema_cache.note_use(config, transaction, table, table.output()?)?;
                    append_event(
                        config,
                        transaction,
                        CdcEvent {
                            event_id: format!(
                                "{}:{}:{}:{}",
                                header.server_id,
                                position.binlog_file,
                                position.binlog_position,
                                row_ordinal
                            ),
                            source: SourceIdentity {
                                database: table.database.clone(),
                                table: table.table.clone(),
                                server_id: header.server_id,
                            },
                            operation: Operation::Insert,
                            timestamp_unix_seconds: header.timestamp,
                            transaction_id: transaction.gtid.clone(),
                            schema_version: table
                                .schema_version
                                .clone()
                                .context("included table has no schema version")?,
                            schema: EventSchema {
                                columns: table.output()?.clone(),
                                embedded: !config.output.compact(),
                            },
                            position: config.output.include_position().then_some(position),
                            row_ordinal,
                            before: None,
                            after: Some(after),
                        },
                    )?;
                }
            }
        }
        EventData::UpdateRows(rows) => {
            require_transaction(transaction)?;
            let table = table_maps
                .get(&rows.table_id)
                .context("row event has no preceding table-map metadata")?;
            if let Some(schema) = &table.columns {
                for (row_ordinal, (before, after)) in rows.rows.into_iter().enumerate() {
                    let before = event::row(
                        &before.column_values,
                        &table.emitted(&rows.included_columns_before),
                        schema,
                    )?;
                    let after = event::row(
                        &after.column_values,
                        &table.emitted(&rows.included_columns_after),
                        schema,
                    )?;
                    let before = if config.output.compact() {
                        event::changed_columns(before, &after)
                    } else {
                        before
                    };
                    let position = event_pos()?;
                    schema_cache.note_use(config, transaction, table, table.output()?)?;
                    append_event(
                        config,
                        transaction,
                        CdcEvent {
                            event_id: format!(
                                "{}:{}:{}:{}",
                                header.server_id,
                                position.binlog_file,
                                position.binlog_position,
                                row_ordinal
                            ),
                            source: SourceIdentity {
                                database: table.database.clone(),
                                table: table.table.clone(),
                                server_id: header.server_id,
                            },
                            operation: Operation::Update,
                            timestamp_unix_seconds: header.timestamp,
                            transaction_id: transaction.gtid.clone(),
                            schema_version: table
                                .schema_version
                                .clone()
                                .context("included table has no schema version")?,
                            schema: EventSchema {
                                columns: table.output()?.clone(),
                                embedded: !config.output.compact(),
                            },
                            position: config.output.include_position().then_some(position),
                            row_ordinal,
                            before: Some(before),
                            after: Some(after),
                        },
                    )?;
                }
            }
        }
        EventData::DeleteRows(rows) => {
            require_transaction(transaction)?;
            let table = table_maps
                .get(&rows.table_id)
                .context("row event has no preceding table-map metadata")?;
            if let Some(schema) = &table.columns {
                for (row_ordinal, row) in rows.rows.into_iter().enumerate() {
                    let before = event::row(
                        &row.column_values,
                        &table.emitted(&rows.included_columns),
                        schema,
                    )?;
                    let position = event_pos()?;
                    schema_cache.note_use(config, transaction, table, table.output()?)?;
                    append_event(
                        config,
                        transaction,
                        CdcEvent {
                            event_id: format!(
                                "{}:{}:{}:{}",
                                header.server_id,
                                position.binlog_file,
                                position.binlog_position,
                                row_ordinal
                            ),
                            source: SourceIdentity {
                                database: table.database.clone(),
                                table: table.table.clone(),
                                server_id: header.server_id,
                            },
                            operation: Operation::Delete,
                            timestamp_unix_seconds: header.timestamp,
                            transaction_id: transaction.gtid.clone(),
                            schema_version: table
                                .schema_version
                                .clone()
                                .context("included table has no schema version")?,
                            schema: EventSchema {
                                columns: table.output()?.clone(),
                                embedded: !config.output.compact(),
                            },
                            position: config.output.include_position().then_some(position),
                            row_ordinal,
                            before: Some(before),
                            after: None,
                        },
                    )?;
                }
            }
        }
        EventData::Xid(_) => {
            require_transaction(transaction)?;
            commit(
                sink,
                transaction,
                planned_checkpoint,
                delivery_tasks,
                pending_deliveries,
                next_delivery_sequence,
                &header,
                current_file,
                transaction.gtid.clone(),
            )
            .await?;
        }
        EventData::XaPrepare(_) => bail!(
            "XA_PREPARE events are unsupported; refusing to checkpoint an ambiguous transaction"
        ),
        EventData::TransactionPayload(_) => {
            bail!("transaction payload event was not decoded by the selected source adapter")
        }
        EventData::NotSupported => bail!("unsupported binlog event type {}", header.event_type),
    }
    Ok(())
}

/// information_schema.columns: name, column type, charset, data type, key.
type SchemaRow = (String, String, Option<String>, String, Option<String>);

async fn load_schema(pool: &Pool, map: &TableMapEvent) -> Result<(Vec<ColumnSchema>, String)> {
    let mut conn = pool.get_conn().await.with_context(|| {
        format!(
            "reading schema for {}.{}",
            map.database_name, map.table_name
        )
    })?;
    let rows: Vec<SchemaRow> = conn.exec(
        "SELECT COLUMN_NAME, COLUMN_TYPE, CHARACTER_SET_NAME, DATA_TYPE, COLUMN_KEY FROM information_schema.columns WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
        (&map.database_name, &map.table_name),
    ).await.with_context(|| format!("querying schema for {}.{}", map.database_name, map.table_name))?;
    if rows.is_empty() {
        bail!(
            "no schema metadata is available for {}.{}",
            map.database_name,
            map.table_name
        );
    }
    let canonical = serde_json::to_vec(&rows)?;
    let version = format!("sha256:{:x}", Sha256::digest(canonical));
    let columns = rows
        .into_iter()
        .map(|(name, kind, charset, data_type, key_type)| ColumnSchema {
            unsigned: kind.to_ascii_lowercase().contains("unsigned"),
            sql_type: kind,
            binary: !matches!(
                charset.as_deref().map(str::to_ascii_lowercase).as_deref(),
                Some("utf8" | "utf8mb3" | "utf8mb4" | "ascii")
            ) && matches!(
                data_type.as_str(),
                "char"
                    | "varchar"
                    | "tinytext"
                    | "text"
                    | "mediumtext"
                    | "longtext"
                    | "binary"
                    | "varbinary"
            ),
            primary_key: key_type.as_deref() == Some("PRI"),
            name,
        })
        .collect();
    Ok((columns, version))
}

fn require_transaction(transaction: &Transaction) -> Result<()> {
    if !transaction.active {
        bail!("row/commit event arrived outside a transaction; refusing to emit or checkpoint it");
    }
    Ok(())
}

fn append_event(config: &Config, tx: &mut Transaction, event: CdcEvent) -> Result<()> {
    let bytes = serde_json::to_vec(&event)?.len();
    if tx.events.len() + 1 > config.pipeline.max_transaction_events {
        bail!("transaction exceeds max_transaction_events; no checkpoint advanced");
    }
    if tx.bytes.saturating_add(bytes) > config.pipeline.max_transaction_bytes {
        bail!("transaction exceeds max_transaction_bytes; no checkpoint advanced");
    }
    tx.bytes += bytes;
    tx.events.push(event);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn commit(
    sink: &Arc<dyn Sink>,
    tx: &mut Transaction,
    planned_checkpoint: &mut Option<Checkpoint>,
    delivery_tasks: &mut JoinSet<Result<(usize, usize)>>,
    pending_deliveries: &mut VecDeque<PendingDelivery>,
    next_delivery_sequence: &mut usize,
    header: &EventHeader,
    current_file: &Option<String>,
    gtid: Option<String>,
) -> Result<()> {
    if !tx.active {
        bail!("commit boundary received without an active transaction");
    }
    let checkpoint = Checkpoint {
        binlog_file: current_file
            .clone()
            .context("cannot checkpoint before binlog filename is known")?,
        binlog_position: header.next_event_position,
        gtid: gtid.or_else(|| tx.gtid.clone()),
        gtid_set: if tx.gtid_set.is_some() {
            tx.gtid_set.clone()
        } else {
            planned_checkpoint
                .as_ref()
                .and_then(|cp| cp.gtid_set.clone())
        },
    };
    let event_count = tx.events.len();
    let events = std::mem::take(&mut tx.events);
    let schemas = std::mem::take(&mut tx.schemas);
    let sequence = *next_delivery_sequence;
    *next_delivery_sequence = next_delivery_sequence.wrapping_add(1);
    let sink = sink.clone();
    delivery_tasks.spawn(async move {
        sink.write_transaction(sequence, &schemas, &events).await?;
        sink.flush().await?;
        Ok((sequence, event_count))
    });
    pending_deliveries.push_back(PendingDelivery {
        sequence,
        checkpoint: checkpoint.clone(),
        event_count,
        acknowledged: false,
        committed_at: Instant::now(),
    });
    *planned_checkpoint = Some(checkpoint);
    tx.clear();
    Ok(())
}

fn apply_delivery_result(
    result: Option<std::result::Result<Result<(usize, usize)>, tokio::task::JoinError>>,
    pending: &mut VecDeque<PendingDelivery>,
    checkpoint_writer: &mut CheckpointWriter,
    shared: &SharedCheckpoint,
    metrics: &Metrics,
) -> Result<()> {
    let task_result = result.context("Kafka delivery worker ended unexpectedly")?;
    let delivery_result = task_result.context("Kafka delivery worker panicked")?;
    let (sequence, event_count) = match delivery_result {
        Ok(delivered) => delivered,
        Err(error) => {
            // Persist the acknowledged progress so a restart replays as little as possible.
            checkpoint_writer.flush(metrics)?;
            metrics.delivery_failed();
            metrics.sink_ready(false);
            return Err(error.context(DeliveryFailed));
        }
    };
    let delivery = pending
        .iter_mut()
        .find(|delivery| delivery.sequence == sequence)
        .context("delivery acknowledgement has no matching source transaction")?;
    delivery.acknowledged = true;
    delivery.event_count = event_count;
    metrics.commit_to_ack(delivery.committed_at.elapsed());

    while pending
        .front()
        .is_some_and(|delivery| delivery.acknowledged)
    {
        let delivery = pending.pop_front().expect("front delivery was present");
        checkpoint_writer.advance(delivery.checkpoint, shared, metrics, false)?;
        metrics.transaction_delivered(delivery.event_count);
        info!(
            event_count = delivery.event_count,
            "committed transaction delivered"
        );
    }
    Ok(())
}

async fn drain_deliveries(
    delivery_tasks: &mut JoinSet<Result<(usize, usize)>>,
    pending: &mut VecDeque<PendingDelivery>,
    checkpoint_writer: &mut CheckpointWriter,
    shared: &SharedCheckpoint,
    metrics: &Metrics,
) -> Result<()> {
    while !pending.is_empty() {
        let result = delivery_tasks.join_next().await;
        apply_delivery_result(result, pending, checkpoint_writer, shared, metrics)?;
    }
    Ok(())
}

const PERF_LOG_INTERVAL: Duration = Duration::from_secs(10);

/// Log cumulative schema-load and commit-to-acknowledgement timings. Periodic
/// summaries are skipped while idle; the final summary is always logged.
fn log_perf_summary(metrics: &Metrics, last_deliveries: &mut u64, final_summary: bool) {
    let summary = metrics.perf_summary();
    if !final_summary && summary.deliveries == *last_deliveries {
        return;
    }
    *last_deliveries = summary.deliveries;
    info!(
        final_summary,
        events = summary.events,
        schema_loads = summary.schema_loads,
        schema_load_p50_us = summary.schema_load_p50_us,
        schema_load_p95_us = summary.schema_load_p95_us,
        schema_load_total_ms = summary.schema_load_total_ms,
        deliveries = summary.deliveries,
        commit_to_ack_p50_us = summary.commit_to_ack_p50_us,
        commit_to_ack_p95_us = summary.commit_to_ack_p95_us,
        commit_to_ack_max_us = summary.commit_to_ack_max_us,
        "perf summary"
    );
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        if let Ok(mut terminate) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {},
                _ = terminate.recv() => {},
            }
        } else {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn is_ddl(sql: &str) -> bool {
    [
        "create ",
        "alter ",
        "drop ",
        "rename ",
        "truncate ",
        "repair ",
        "optimize ",
    ]
    .iter()
    .any(|prefix| sql.starts_with(prefix))
}

fn is_supported_column_ddl(sql: &str) -> bool {
    let tokens: Vec<&str> = sql.split_whitespace().collect();
    if tokens.len() < 6 || tokens[0] != "alter" || tokens[1] != "table" {
        return false;
    }
    let Some(action_index) = tokens.iter().enumerate().skip(3).find_map(|(i, token)| {
        matches!(*token, "add" | "drop" | "modify" | "change" | "rename").then_some(i)
    }) else {
        return false;
    };
    let action = tokens[action_index];
    let rest = &tokens[action_index + 1..];
    let valid = match action {
        "add" | "drop" | "modify" => {
            let rest = rest.strip_prefix(&["column"]).unwrap_or(rest);
            !rest.is_empty()
                && !matches!(
                    rest[0],
                    "index"
                        | "key"
                        | "constraint"
                        | "primary"
                        | "unique"
                        | "foreign"
                        | "check"
                        | "fulltext"
                        | "spatial"
                )
        }
        "change" => {
            let rest = rest.strip_prefix(&["column"]).unwrap_or(rest);
            rest.len() >= 3
        }
        "rename" => rest.len() >= 4 && rest[0] == "column" && rest[2] == "to",
        _ => false,
    };
    valid && !has_top_level_comma(&sql[sql.find(action).unwrap_or(0)..])
}

fn has_top_level_comma(sql: &str) -> bool {
    let mut depth = 0usize;
    let mut quote = None;
    let mut escaped = false;
    for ch in sql.chars() {
        if let Some(current_quote) = quote {
            if escaped {
                escaped = false;
            } else if ch == '\\' && current_quote != '`' {
                escaped = true;
            } else if ch == current_quote {
                quote = None;
            }
            continue;
        }
        match ch {
            '\'' | '"' | '`' => quote = Some(ch),
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => return true,
            _ => {}
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use mysql_binlog_connector_rust::event::event_header::EventHeader;

    #[test]
    fn compact_output_attaches_each_schema_version_once_until_cleared() {
        let mut config = Config::default();
        config.output.format = crate::config::OutputFormat::Compact;
        let columns = Arc::new(Vec::new());
        let table = ResolvedTable {
            database: "d".into(),
            table: "t".into(),
            columns: Some(columns.clone()),
            output: Some(columns.clone()),
            mask: None,
            schema_version: Some("sha256:v1".into()),
        };
        let mut cache = SchemaCache::default();
        let mut tx = Transaction::new();
        cache.note_use(&config, &mut tx, &table, &columns).unwrap();
        cache.note_use(&config, &mut tx, &table, &columns).unwrap();
        assert_eq!(tx.schemas.len(), 1);
        assert_eq!(tx.schemas[0].record_type, "schema");

        let mut next = Transaction::new();
        cache
            .note_use(&config, &mut next, &table, &columns)
            .unwrap();
        assert!(
            next.schemas.is_empty(),
            "already delivered with the earlier transaction"
        );

        // After DDL, reconnect or rollback the cache is cleared and the record is re-sent.
        cache.clear();
        cache
            .note_use(&config, &mut next, &table, &columns)
            .unwrap();
        assert_eq!(next.schemas.len(), 1);

        // Full output never emits separate schema records.
        let mut full_tx = Transaction::new();
        SchemaCache::default()
            .note_use(&Config::default(), &mut full_tx, &table, &columns)
            .unwrap();
        assert!(full_tx.schemas.is_empty());
    }

    #[test]
    fn schema_cache_entry_is_reused_only_for_an_identical_table_map() {
        let map = TableMapEvent {
            table_id: 7,
            database_name: "app".into(),
            table_name: "orders".into(),
            column_types: vec![3, 15],
            column_metas: vec![0, 255],
            null_bits: vec![false, true],
            table_metadata: None,
        };
        let cached = CachedSchema {
            column_types: map.column_types.clone(),
            column_metas: map.column_metas.clone(),
            null_bits: map.null_bits.clone(),
            schema: TableSchema {
                columns: Arc::new(Vec::new()),
                output: Arc::new(Vec::new()),
                mask: None,
                version: "sha256:x".into(),
            },
        };
        // A new table id for the same table (every statement gets one) still hits.
        assert!(cached.matches(&TableMapEvent {
            table_id: 8,
            ..map.clone()
        }));
        // Same width but a changed type, length or nullability forces a reload.
        assert!(!cached.matches(&TableMapEvent {
            column_types: vec![8, 15],
            ..map.clone()
        }));
        assert!(!cached.matches(&TableMapEvent {
            column_metas: vec![0, 1020],
            ..map.clone()
        }));
        assert!(!cached.matches(&TableMapEvent {
            null_bits: vec![true, true],
            ..map.clone()
        }));
        assert!(!cached.matches(&TableMapEvent {
            column_types: vec![3],
            ..map
        }));
    }

    struct TestSink {
        bytes: Mutex<Vec<u8>>,
    }
    #[async_trait::async_trait]
    impl Sink for TestSink {
        async fn write_transaction(
            &self,
            _sequence: usize,
            _schemas: &[SchemaRecord],
            events: &[CdcEvent],
        ) -> Result<()> {
            let mut bytes = self.bytes.lock().unwrap();
            for event in events {
                bytes.extend(serde_json::to_vec(event)?);
                bytes.push(b'\n');
            }
            Ok(())
        }
        async fn flush(&self) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn transaction_buffer_enforces_limits() {
        let mut c = Config::default();
        c.pipeline.max_transaction_events = 0;
        let mut tx = Transaction::new();
        tx.begin(None, None).unwrap();
        let event = CdcEvent {
            event_id: "test".into(),
            source: SourceIdentity {
                database: "d".into(),
                table: "t".into(),
                server_id: 1,
            },
            operation: Operation::Insert,
            timestamp_unix_seconds: 1,
            transaction_id: None,
            schema_version: "sha256:test".into(),
            schema: EventSchema::default(),
            position: Some(EventPosition {
                binlog_file: "b".into(),
                binlog_position: 10,
            }),
            row_ordinal: 0,
            before: None,
            after: Some(Default::default()),
        };
        assert!(append_event(&c, &mut tx, event).is_err());
    }

    #[test]
    fn transaction_gtid_set_includes_the_committed_gtid() {
        let uuid = "24bc7850-2c16-11e6-a073-0242ac110002";
        let mut tx = Transaction::new();
        tx.begin(Some(format!("{uuid}:9")), Some(format!("{uuid}:1-8")))
            .unwrap();
        assert_eq!(tx.gtid_set.as_deref(), Some(format!("{uuid}:1-9").as_str()));
    }

    #[test]
    fn ddl_detection_is_conservative_for_common_statements() {
        assert!(is_ddl("alter table orders add column x int"));
        assert!(!is_ddl("insert into orders values (1)"));
        assert!(is_supported_column_ddl(
            "alter table orders add column x int"
        ));
        assert!(is_supported_column_ddl("alter table orders drop column x"));
        assert!(is_supported_column_ddl(
            "alter table orders rename column x to y"
        ));
        assert!(!is_supported_column_ddl(
            "alter table orders add column x int, drop column y"
        ));
        assert!(!is_supported_column_ddl(
            "alter table orders add index idx_x (x)"
        ));
    }

    #[tokio::test]
    async fn checkpoint_only_moves_after_stdout_flush_and_full_commit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("checkpoint.json");
        let shared = Arc::new(Mutex::new(None));
        let mut checkpoint_writer =
            CheckpointWriter::new(path.clone(), None, Duration::from_secs(60));
        let mut tx = Transaction::new();
        tx.begin(Some("24bc7850-2c16-11e6-a073-0242ac110002:9".into()), None)
            .unwrap();
        let output: Arc<dyn Sink> = Arc::new(TestSink {
            bytes: Mutex::new(Vec::new()),
        });
        let metrics = Metrics::default();
        let mut delivery_tasks = JoinSet::new();
        let mut pending_deliveries = VecDeque::new();
        let mut next_sequence = 0;
        let mut planned_checkpoint = None;
        let header = EventHeader {
            timestamp: 1,
            event_type: 16,
            server_id: 1,
            event_length: 27,
            next_event_position: 99,
            event_flags: 0,
        };
        commit(
            &output,
            &mut tx,
            &mut planned_checkpoint,
            &mut delivery_tasks,
            &mut pending_deliveries,
            &mut next_sequence,
            &header,
            &Some("bin.000001".into()),
            None,
        )
        .await
        .unwrap();
        assert!(shared.lock().unwrap().is_none());
        drain_deliveries(
            &mut delivery_tasks,
            &mut pending_deliveries,
            &mut checkpoint_writer,
            &shared,
            &metrics,
        )
        .await
        .unwrap();
        assert_eq!(shared.lock().unwrap().as_ref().unwrap().binlog_position, 99);
        checkpoint_writer.flush(&metrics).unwrap();
        assert_eq!(
            checkpoint::load(&path).unwrap().unwrap().binlog_position,
            99
        );
    }

    /// A sink whose transaction deliveries complete only when the test releases
    /// them, in any order and with any result, like acknowledgements arriving
    /// from different Kafka partitions.
    struct GatedSink {
        gates: Mutex<HashMap<usize, tokio::sync::oneshot::Receiver<Result<()>>>>,
    }

    #[async_trait::async_trait]
    impl Sink for GatedSink {
        async fn write_transaction(
            &self,
            sequence: usize,
            _schemas: &[SchemaRecord],
            _events: &[CdcEvent],
        ) -> Result<()> {
            let gate = self
                .gates
                .lock()
                .unwrap()
                .remove(&sequence)
                .expect("gate per sequence");
            gate.await.expect("test keeps every gate sender")
        }
        async fn flush(&self) -> Result<()> {
            Ok(())
        }
    }

    struct GatedHarness {
        sink: Arc<dyn Sink>,
        releases: Vec<Option<tokio::sync::oneshot::Sender<Result<()>>>>,
        delivery_tasks: JoinSet<Result<(usize, usize)>>,
        pending: VecDeque<PendingDelivery>,
        writer: CheckpointWriter,
        shared: SharedCheckpoint,
        metrics: Metrics,
        _dir: tempfile::TempDir,
    }

    impl GatedHarness {
        /// Commit `positions.len()` transactions, one per binlog position.
        async fn commit_all(positions: &[u32]) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let mut gates = HashMap::new();
            let mut releases = Vec::new();
            for sequence in 0..positions.len() {
                let (release, gate) = tokio::sync::oneshot::channel();
                gates.insert(sequence, gate);
                releases.push(Some(release));
            }
            let sink: Arc<dyn Sink> = Arc::new(GatedSink {
                gates: Mutex::new(gates),
            });
            let mut harness = Self {
                sink,
                releases,
                delivery_tasks: JoinSet::new(),
                pending: VecDeque::new(),
                writer: CheckpointWriter::new(dir.path().join("cp.json"), None, Duration::ZERO),
                shared: Arc::new(Mutex::new(None)),
                metrics: Metrics::default(),
                _dir: dir,
            };
            let mut next_sequence = 0;
            let mut planned = None;
            for &position in positions {
                let mut tx = Transaction::new();
                tx.begin(None, None).unwrap();
                let header = EventHeader {
                    timestamp: 1,
                    event_type: 16,
                    server_id: 1,
                    event_length: 27,
                    next_event_position: position,
                    event_flags: 0,
                };
                commit(
                    &harness.sink,
                    &mut tx,
                    &mut planned,
                    &mut harness.delivery_tasks,
                    &mut harness.pending,
                    &mut next_sequence,
                    &header,
                    &Some("bin.000001".into()),
                    None,
                )
                .await
                .unwrap();
            }
            harness
        }

        /// Complete one delivery and apply its result, as the pipeline loop does.
        async fn ack(&mut self, sequence: usize, result: Result<()>) -> Result<()> {
            self.releases[sequence]
                .take()
                .unwrap()
                .send(result)
                .ok()
                .unwrap();
            let joined = self.delivery_tasks.join_next().await;
            apply_delivery_result(
                joined,
                &mut self.pending,
                &mut self.writer,
                &self.shared,
                &self.metrics,
            )
        }

        fn checkpoint(&self) -> Option<u32> {
            self.shared
                .lock()
                .unwrap()
                .as_ref()
                .map(|cp| cp.binlog_position)
        }
    }

    #[tokio::test]
    async fn out_of_order_acknowledgements_advance_the_checkpoint_in_source_order() {
        let mut h = GatedHarness::commit_all(&[100, 200, 300]).await;
        h.ack(2, Ok(())).await.unwrap();
        assert_eq!(
            h.checkpoint(),
            None,
            "a later ack must not pass earlier unacked work"
        );
        h.ack(1, Ok(())).await.unwrap();
        assert_eq!(h.checkpoint(), None);
        h.ack(0, Ok(())).await.unwrap();
        assert_eq!(
            h.checkpoint(),
            Some(300),
            "all three now acknowledged in order"
        );
        assert!(h.pending.is_empty());
        h.writer.flush(&h.metrics).unwrap();
        assert_eq!(
            checkpoint::load(&h.writer.path)
                .unwrap()
                .unwrap()
                .binlog_position,
            300
        );
    }

    #[tokio::test]
    async fn a_failed_delivery_stops_the_checkpoint_before_it_even_when_later_ones_succeed() {
        let mut h = GatedHarness::commit_all(&[100, 200, 300]).await;
        h.ack(0, Ok(())).await.unwrap();
        assert_eq!(h.checkpoint(), Some(100));
        h.ack(2, Ok(())).await.unwrap();
        assert_eq!(h.checkpoint(), Some(100));
        // Transaction 1 fails on one partition: the pipeline must stop with an
        // error and the durable checkpoint must not pass position 100.
        let error = h
            .ack(1, Err(anyhow::anyhow!("partition 7 rejected the batch")))
            .await;
        let error = error.unwrap_err();
        assert!(
            error.downcast_ref::<DeliveryFailed>().is_some(),
            "classified for pipeline.delivery_retries"
        );
        assert_eq!(h.checkpoint(), Some(100));
        h.writer.flush(&h.metrics).unwrap();
        assert_eq!(
            checkpoint::load(&h.writer.path)
                .unwrap()
                .unwrap()
                .binlog_position,
            100
        );
    }
}
