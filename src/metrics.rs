use anyhow::{Context, Result};
use std::sync::{
    Mutex,
    atomic::{AtomicI64, AtomicU64, Ordering},
};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use tracing::info;

#[derive(Default)]
pub struct Metrics {
    transactions_total: AtomicU64,
    events_total: AtomicU64,
    reconnects_total: AtomicU64,
    source_connected: AtomicI64,
    queue_depth: AtomicI64,
    last_checkpoint_timestamp_seconds: AtomicU64,
    last_checkpoint_position: AtomicU64,
    schema_versions_total: AtomicU64,
    delivery_failures_total: AtomicU64,
    sink_ready: AtomicI64,
    in_flight_transactions: AtomicI64,
    sink_restarts_total: AtomicU64,
    schema_load: Mutex<Histogram>,
    commit_to_ack: Mutex<Histogram>,
}

/// Bounded log-linear latency histogram in microseconds (about 12% bucket width).
pub struct Histogram {
    buckets: Vec<u64>,
    count: u64,
    sum_us: u64,
    max_us: u64,
}

const SUB_BUCKETS: u64 = 8;

impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: vec![0; (64 * SUB_BUCKETS) as usize],
            count: 0,
            sum_us: 0,
            max_us: 0,
        }
    }
}

impl Histogram {
    fn index(value: u64) -> usize {
        if value < SUB_BUCKETS {
            return value as usize;
        }
        let exponent = 63 - u64::from(value.leading_zeros());
        let mantissa = (value >> (exponent - 3)) & (SUB_BUCKETS - 1);
        (exponent * SUB_BUCKETS + mantissa) as usize
    }

    fn upper_bound(index: usize) -> u64 {
        let index = index as u64;
        if index < SUB_BUCKETS {
            return index;
        }
        let exponent = index / SUB_BUCKETS;
        let mantissa = index % SUB_BUCKETS;
        ((SUB_BUCKETS + mantissa + 1) << (exponent - 3)).saturating_sub(1)
    }

    pub fn record(&mut self, duration: Duration) {
        let micros = u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        self.buckets[Self::index(micros)] += 1;
        self.count += 1;
        self.sum_us = self.sum_us.saturating_add(micros);
        self.max_us = self.max_us.max(micros);
    }

    /// Upper bound of the bucket holding the given quantile, capped at the observed maximum.
    pub fn quantile_us(&self, quantile: f64) -> u64 {
        if self.count == 0 {
            return 0;
        }
        let rank = ((self.count as f64) * quantile).ceil().max(1.0) as u64;
        let mut seen = 0;
        for (index, count) in self.buckets.iter().enumerate() {
            seen += count;
            if seen >= rank {
                return Self::upper_bound(index).min(self.max_us);
            }
        }
        self.max_us
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct PerfSummary {
    pub schema_loads: u64,
    pub schema_load_p50_us: u64,
    pub schema_load_p95_us: u64,
    pub schema_load_total_ms: u64,
    pub deliveries: u64,
    pub commit_to_ack_p50_us: u64,
    pub commit_to_ack_p95_us: u64,
    pub commit_to_ack_max_us: u64,
    pub events: u64,
}

impl Metrics {
    pub fn transactions_delivered(&self) -> u64 {
        self.transactions_total.load(Ordering::Relaxed)
    }

    pub fn delivery_failed(&self) {
        self.delivery_failures_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn sink_ready(&self, ready: bool) {
        self.sink_ready.store(i64::from(ready), Ordering::Relaxed);
    }

    pub fn in_flight(&self, transactions: usize) {
        self.in_flight_transactions
            .store(transactions as i64, Ordering::Relaxed);
    }

    /// Liveness and readiness. Ready means the binlog source is connected and
    /// the sink is accepting deliveries (not failed or waiting to retry).
    pub fn readiness(&self) -> (bool, String) {
        let source = self.source_connected.load(Ordering::Relaxed) == 1;
        let sink = self.sink_ready.load(Ordering::Relaxed) == 1;
        let last_checkpoint = self
            .last_checkpoint_timestamp_seconds
            .load(Ordering::Relaxed);
        let age = (last_checkpoint > 0).then(|| unix_seconds().saturating_sub(last_checkpoint));
        let body = serde_json::json!({
            "ready": source && sink,
            "source_connected": source,
            "sink_ready": sink,
            "in_flight_transactions": self.in_flight_transactions.load(Ordering::Relaxed),
            "seconds_since_checkpoint": age,
        });
        (source && sink, format!("{body}\n"))
    }

    pub fn sink_restarted(&self) {
        self.sink_restarts_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn transaction_delivered(&self, event_count: usize) {
        self.transactions_total.fetch_add(1, Ordering::Relaxed);
        self.events_total
            .fetch_add(event_count as u64, Ordering::Relaxed);
        self.last_checkpoint_timestamp_seconds
            .store(unix_seconds(), Ordering::Relaxed);
    }

    pub fn checkpoint_position(&self, position: u32) {
        self.last_checkpoint_position
            .store(position as u64, Ordering::Relaxed);
        self.last_checkpoint_timestamp_seconds
            .store(unix_seconds(), Ordering::Relaxed);
    }

    pub fn reconnect(&self) {
        self.reconnects_total.fetch_add(1, Ordering::Relaxed);
        self.source_connected.store(0, Ordering::Relaxed);
    }

    pub fn connected(&self, connected: bool) {
        self.source_connected
            .store(i64::from(connected), Ordering::Relaxed);
    }

    pub fn queue_depth(&self, depth: usize) {
        self.queue_depth.store(depth as i64, Ordering::Relaxed);
    }

    pub fn schema_load(&self, duration: Duration) {
        self.schema_load
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .record(duration);
    }

    pub fn commit_to_ack(&self, duration: Duration) {
        self.commit_to_ack
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .record(duration);
    }

    pub fn perf_summary(&self) -> PerfSummary {
        let schema = self.schema_load.lock().unwrap_or_else(|p| p.into_inner());
        let ack = self.commit_to_ack.lock().unwrap_or_else(|p| p.into_inner());
        PerfSummary {
            schema_loads: schema.count,
            schema_load_p50_us: schema.quantile_us(0.50),
            schema_load_p95_us: schema.quantile_us(0.95),
            schema_load_total_ms: schema.sum_us / 1000,
            deliveries: ack.count,
            commit_to_ack_p50_us: ack.quantile_us(0.50),
            commit_to_ack_p95_us: ack.quantile_us(0.95),
            commit_to_ack_max_us: ack.max_us,
            events: self.events_total.load(Ordering::Relaxed),
        }
    }

    pub fn schema_version_seen(&self) {
        self.schema_versions_total.fetch_add(1, Ordering::Relaxed);
    }

    fn exposition(&self) -> String {
        let ack = self.commit_to_ack.lock().unwrap_or_else(|p| p.into_inner());
        format!(
            "# HELP binflux_transactions_delivered_total Committed source transactions delivered.\n# TYPE binflux_transactions_delivered_total counter\nbinflux_transactions_delivered_total {}\n# HELP binflux_events_delivered_total Row events delivered.\n# TYPE binflux_events_delivered_total counter\nbinflux_events_delivered_total {}\n# HELP binflux_source_reconnects_total Source reconnect attempts.\n# TYPE binflux_source_reconnects_total counter\nbinflux_source_reconnects_total {}\n# HELP binflux_source_connected Whether the source binlog stream is connected.\n# TYPE binflux_source_connected gauge\nbinflux_source_connected {}\n# HELP binflux_source_queue_depth Number of source messages waiting in the pipeline.\n# TYPE binflux_source_queue_depth gauge\nbinflux_source_queue_depth {}\n# HELP binflux_checkpoint_timestamp_seconds Unix time of the latest committed checkpoint.\n# TYPE binflux_checkpoint_timestamp_seconds gauge\nbinflux_checkpoint_timestamp_seconds {}\n# HELP binflux_checkpoint_position Binlog position of the latest checkpoint.\n# TYPE binflux_checkpoint_position gauge\nbinflux_checkpoint_position {}\n# HELP binflux_schema_versions_seen_total Table-map schema versions observed.\n# TYPE binflux_schema_versions_seen_total counter\nbinflux_schema_versions_seen_total {}\n# HELP binflux_sink_delivery_failures_total Transaction deliveries the sink failed.\n# TYPE binflux_sink_delivery_failures_total counter\nbinflux_sink_delivery_failures_total {}\n# HELP binflux_sink_restarts_total Sink sessions restarted from the checkpoint after a delivery failure.\n# TYPE binflux_sink_restarts_total counter\nbinflux_sink_restarts_total {}\n# HELP binflux_sink_ready Whether the sink is accepting deliveries.\n# TYPE binflux_sink_ready gauge\nbinflux_sink_ready {}\n# HELP binflux_sink_in_flight_transactions Committed transactions awaiting sink acknowledgement.\n# TYPE binflux_sink_in_flight_transactions gauge\nbinflux_sink_in_flight_transactions {}\n# HELP binflux_sink_ack_latency_seconds Time from source commit to sink acknowledgement.\n# TYPE binflux_sink_ack_latency_seconds summary\nbinflux_sink_ack_latency_seconds{{quantile=\"0.5\"}} {}\nbinflux_sink_ack_latency_seconds{{quantile=\"0.95\"}} {}\nbinflux_sink_ack_latency_seconds_sum {}\nbinflux_sink_ack_latency_seconds_count {}\n",
            self.transactions_total.load(Ordering::Relaxed),
            self.events_total.load(Ordering::Relaxed),
            self.reconnects_total.load(Ordering::Relaxed),
            self.source_connected.load(Ordering::Relaxed),
            self.queue_depth.load(Ordering::Relaxed),
            self.last_checkpoint_timestamp_seconds
                .load(Ordering::Relaxed),
            self.last_checkpoint_position.load(Ordering::Relaxed),
            self.schema_versions_total.load(Ordering::Relaxed),
            self.delivery_failures_total.load(Ordering::Relaxed),
            self.sink_restarts_total.load(Ordering::Relaxed),
            self.sink_ready.load(Ordering::Relaxed),
            self.in_flight_transactions.load(Ordering::Relaxed),
            ack.quantile_us(0.50) as f64 / 1e6,
            ack.quantile_us(0.95) as f64 / 1e6,
            ack.sum_us as f64 / 1e6,
            ack.count,
        )
    }

    pub async fn serve(self: std::sync::Arc<Self>, address: String) -> Result<JoinHandle<()>> {
        let listener = TcpListener::bind(&address)
            .await
            .with_context(|| format!("binding Prometheus metrics listener at {address}"))?;
        info!(%address, "Prometheus metrics endpoint listening");
        Ok(tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let metrics = self.clone();
                tokio::spawn(async move {
                    let _ = respond(stream, metrics).await;
                });
            }
        }))
    }
}

async fn respond(mut stream: TcpStream, metrics: std::sync::Arc<Metrics>) -> Result<()> {
    let mut request = [0u8; 1024];
    let read = stream.read(&mut request).await?;
    let request = String::from_utf8_lossy(&request[..read]);
    let path = request
        .strip_prefix("GET ")
        .and_then(|rest| rest.split_whitespace().next())
        .unwrap_or("");
    let (status, content_type, body) = route(path, &metrics);
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await?;
    Ok(())
}

/// `GET /metrics` (Prometheus), `/health` (liveness: the process is serving),
/// `/ready` (readiness: 200 only while source and sink are both up, else 503).
fn route(path: &str, metrics: &Metrics) -> (&'static str, &'static str, String) {
    match path {
        "/metrics" => (
            "200 OK",
            "text/plain; version=0.0.4; charset=utf-8",
            metrics.exposition(),
        ),
        "/health" => ("200 OK", "text/plain; charset=utf-8", "ok\n".into()),
        "/ready" => {
            let (ready, body) = metrics.readiness();
            let status = if ready {
                "200 OK"
            } else {
                "503 Service Unavailable"
            };
            (status, "application/json", body)
        }
        _ => (
            "404 Not Found",
            "text/plain; charset=utf-8",
            "not found\n".into(),
        ),
    }
}

fn unix_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::{Histogram, Metrics};
    use std::{sync::Arc, time::Duration};

    #[test]
    fn health_and_readiness_routes() {
        let metrics = Metrics::default();
        assert_eq!(super::route("/health", &metrics).0, "200 OK");
        let (status, _, body) = super::route("/ready", &metrics);
        assert_eq!(status, "503 Service Unavailable");
        assert!(body.contains("\"source_connected\":false"));
        metrics.connected(true);
        assert_eq!(
            super::route("/ready", &metrics).0,
            "503 Service Unavailable",
            "sink not ready yet"
        );
        metrics.sink_ready(true);
        assert_eq!(super::route("/ready", &metrics).0, "200 OK");
        metrics.sink_ready(false); // delivery failed / retry backoff
        assert_eq!(
            super::route("/ready", &metrics).0,
            "503 Service Unavailable"
        );
        assert_eq!(super::route("/nope", &metrics).0, "404 Not Found");
        let exposition = super::route("/metrics", &metrics).2;
        for name in [
            "binflux_sink_ready 0",
            "binflux_sink_in_flight_transactions 0",
            "binflux_sink_ack_latency_seconds_count 0",
        ] {
            assert!(exposition.contains(name), "missing {name}");
        }
    }

    #[test]
    fn histogram_quantiles_are_within_bucket_precision() {
        let mut histogram = Histogram::default();
        for micros in 1..=1000u64 {
            histogram.record(Duration::from_micros(micros));
        }
        let p50 = histogram.quantile_us(0.50);
        let p95 = histogram.quantile_us(0.95);
        assert!((500..=575).contains(&p50), "p50 {p50}");
        assert!((950..=1000).contains(&p95), "p95 {p95}");
        assert_eq!(histogram.quantile_us(1.0), 1000);
        assert_eq!(Histogram::default().quantile_us(0.5), 0);
    }

    #[test]
    fn perf_summary_reports_recorded_timings() {
        let metrics = Metrics::default();
        metrics.schema_load(Duration::from_millis(2));
        metrics.commit_to_ack(Duration::from_millis(7));
        let summary = metrics.perf_summary();
        assert_eq!(summary.schema_loads, 1);
        assert_eq!(summary.schema_load_total_ms, 2);
        assert_eq!(summary.deliveries, 1);
        assert_eq!(summary.commit_to_ack_max_us, 7000);
    }

    #[test]
    fn exposition_reports_transaction_and_connection_metrics() {
        let metrics = Arc::new(Metrics::default());
        metrics.transaction_delivered(3);
        metrics.connected(true);
        let output = metrics.exposition();
        assert!(output.contains("binflux_transactions_delivered_total 1"));
        assert!(output.contains("binflux_events_delivered_total 3"));
        assert!(output.contains("binflux_source_connected 1"));
    }
}
