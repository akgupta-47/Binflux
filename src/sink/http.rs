//! HTTP sink: one POST per committed transaction, NDJSON body (schema records
//! first in compact output, then row events). A 2xx response is the
//! acknowledgement; anything else fails the delivery, which stops the
//! checkpoint and triggers `pipeline.delivery_retries`.

use super::Sink;
use crate::{
    config::HttpConfig,
    event::{CdcEvent, SchemaRecord},
};
use anyhow::{Context, Result, bail};
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use std::{env, time::Duration};
use tracing::info;

pub struct HttpSink {
    client: reqwest::Client,
    url: String,
}

impl HttpSink {
    pub fn new(config: &HttpConfig) -> Result<Self> {
        let mut headers = HeaderMap::new();
        for (name, value) in &config.headers {
            headers.insert(
                HeaderName::from_bytes(name.as_bytes())
                    .with_context(|| format!("invalid http.headers name {name:?}"))?,
                HeaderValue::from_str(value)
                    .with_context(|| format!("invalid http.headers value for {name:?}"))?,
            );
        }
        if let Some(variable) = &config.authorization_env {
            let value = env::var(variable).with_context(|| {
                format!("HTTP authorization environment variable {variable} is required")
            })?;
            let mut value = HeaderValue::from_str(&value)
                .with_context(|| format!("{variable} is not a valid Authorization header value"))?;
            value.set_sensitive(true);
            headers.insert(reqwest::header::AUTHORIZATION, value);
        }
        let client = reqwest::Client::builder()
            .use_rustls_tls()
            .default_headers(headers)
            .timeout(Duration::from_millis(config.timeout_ms))
            .build()
            .context("building the HTTP sink client")?;
        info!(url = %config.url, "HTTP sink configured");
        Ok(Self {
            client,
            url: config.url.clone(),
        })
    }
}

/// NDJSON body for one transaction: schema records, then row events.
pub fn body(schemas: &[SchemaRecord], events: &[CdcEvent]) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    for schema in schemas {
        serde_json::to_writer(&mut body, schema)?;
        body.push(b'\n');
    }
    for event in events {
        serde_json::to_writer(&mut body, event)?;
        body.push(b'\n');
    }
    Ok(body)
}

#[async_trait::async_trait]
impl Sink for HttpSink {
    async fn write_transaction(
        &self,
        sequence: usize,
        schemas: &[SchemaRecord],
        events: &[CdcEvent],
    ) -> Result<()> {
        // Transactions with no emitted rows (filtered tables, DDL) need no request.
        let (Some(first), Some(last)) = (events.first(), events.last()) else {
            return Ok(());
        };
        let response = self
            .client
            .post(&self.url)
            .header(CONTENT_TYPE, "application/x-ndjson")
            // Stable across replays of the same transaction: usable as an idempotency key.
            .header("Binflux-First-Event-Id", &first.event_id)
            .header("Binflux-Last-Event-Id", &last.event_id)
            .header("Binflux-Event-Count", events.len().to_string())
            .body(body(schemas, events)?)
            .send()
            .await
            .with_context(|| format!("POST {} (transaction {sequence})", self.url))?;
        let status = response.status();
        if !status.is_success() {
            let detail: String = response
                .text()
                .await
                .unwrap_or_default()
                .chars()
                .take(200)
                .collect();
            bail!("HTTP sink {} answered {status}: {detail}", self.url);
        }
        Ok(())
    }

    async fn flush(&self) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::{EventSchema, Operation, SourceIdentity};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    fn event(id: &str) -> CdcEvent {
        CdcEvent {
            event_id: id.into(),
            source: SourceIdentity {
                database: "d".into(),
                table: "t".into(),
                server_id: 1,
            },
            operation: Operation::Insert,
            timestamp_unix_seconds: 1,
            transaction_id: None,
            schema_version: "sha256:v".into(),
            schema: EventSchema::default(),
            position: None,
            row_ordinal: 0,
            before: None,
            after: Some(Default::default()),
        }
    }

    /// One-shot HTTP server answering with `status`; returns the raw request.
    async fn serve_once(status: &'static str) -> (String, tokio::task::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/cdc", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                let n = stream.read(&mut buf).await.unwrap();
                request.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&request);
                if let Some(end) = text.find("\r\n\r\n") {
                    let length: usize = text[..end]
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse().unwrap())
                        })
                        .unwrap_or(0);
                    if request.len() >= end + 4 + length {
                        break;
                    }
                }
            }
            let reply =
                format!("HTTP/1.1 {status}\r\nContent-Length: 2\r\nConnection: close\r\n\r\nno");
            stream.write_all(reply.as_bytes()).await.unwrap();
            String::from_utf8(request).unwrap()
        });
        (url, handle)
    }

    fn config(url: String) -> HttpConfig {
        HttpConfig {
            url,
            ..HttpConfig::default()
        }
    }

    #[tokio::test]
    async fn posts_one_ndjson_request_per_transaction_and_acks_on_2xx() {
        let (url, server) = serve_once("204 No Content").await;
        let sink = HttpSink::new(&config(url)).unwrap();
        sink.write_transaction(0, &[], &[event("1:f:4:0"), event("1:f:4:1")])
            .await
            .unwrap();
        let request = server.await.unwrap();
        assert!(request.starts_with("POST /cdc HTTP/1.1"));
        let lower = request.to_ascii_lowercase();
        assert!(lower.contains("content-type: application/x-ndjson"));
        assert!(lower.contains("binflux-first-event-id: 1:f:4:0"));
        assert!(lower.contains("binflux-last-event-id: 1:f:4:1"));
        let body = &request[request.find("\r\n\r\n").unwrap() + 4..];
        assert_eq!(body.lines().count(), 2);
    }

    #[tokio::test]
    async fn a_non_2xx_answer_fails_the_delivery() {
        let (url, server) = serve_once("503 Service Unavailable").await;
        let sink = HttpSink::new(&config(url)).unwrap();
        let error = sink
            .write_transaction(0, &[], &[event("1:f:4:0")])
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("503"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn transactions_without_rows_send_nothing() {
        let sink = HttpSink::new(&config("http://127.0.0.1:9/unused".into())).unwrap();
        sink.write_transaction(0, &[], &[]).await.unwrap();
    }
}
