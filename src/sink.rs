pub mod http;
pub mod kafka;
pub mod stdout;

use crate::event::{CdcEvent, SchemaRecord};
use anyhow::Result;

#[async_trait::async_trait]
pub trait Sink: Send + Sync {
    /// Deliver one committed transaction. `schemas` holds the schema records
    /// (compact output only) that this transaction's rows are the first to use.
    async fn write_transaction(
        &self,
        sequence: usize,
        schemas: &[SchemaRecord],
        events: &[CdcEvent],
    ) -> Result<()>;
    async fn flush(&self) -> Result<()>;
    async fn close(&self) -> Result<()> {
        self.flush().await
    }
}
