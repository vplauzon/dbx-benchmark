use std::time::Duration;

use anyhow::{ensure, Result};
use clap::{Parser, ValueEnum};

/// How often each stream hands off the records that have become due.
pub const BATCH_INTERVAL: Duration = Duration::from_millis(100);
/// Upper bound on one batch, in bytes (server limit is 10 MiB).
pub const MAX_BATCH_BYTES: usize = 1_000_000;
/// Distinct device_id values per stream.
pub const DEVICES_PER_STREAM: u64 = 1_000;
/// Time between metrics lines.
pub const METRICS_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, ValueEnum, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Format {
    Json,
    Protobuf,
}

#[derive(Clone, Copy, Debug, ValueEnum, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Content {
    /// Random URL-safe characters.
    Random,
    /// Readable application log lines: level, correlation GUID, message, key=value context.
    Logs,
}

/// Open-loop load generator for Databricks Zerobus Ingest.
///
/// 1 MB = 1,000,000 bytes. Sizes are serialized JSON record bytes.
#[derive(Parser, Clone)]
#[command(version)]
pub struct Config {
    /// Zerobus endpoint, e.g. <workspace-id>.zerobus.<region>.azuredatabricks.net
    #[arg(long)]
    pub endpoint: String,

    /// Workspace URL, e.g. https://adb-<id>.<n>.azuredatabricks.net
    #[arg(long)]
    pub workspace_url: String,

    /// Fully qualified table: catalog.schema.table
    #[arg(long)]
    pub table: String,

    /// Key Vault holding the secrets zerobus-client-id and zerobus-client-secret.
    #[arg(long)]
    pub key_vault_url: String,

    /// Client ID of the user-assigned managed identity used to read Key Vault.
    #[arg(long)]
    pub managed_identity_client_id: String,

    /// Run identifier. Written to the event_type column so SQL can isolate a run.
    #[arg(long)]
    pub run_id: String,

    /// Node name, used in metrics and as the device_id prefix.
    #[arg(long)]
    pub node: String,

    /// Target for THIS process, in MB per minute.
    #[arg(long)]
    pub target_mb_per_min: f64,

    /// Serialized size of each JSON record, in bytes.
    #[arg(long, default_value_t = 1_000)]
    pub record_size: usize,

    /// Number of concurrent Zerobus streams in this process.
    #[arg(long, default_value_t = 1)]
    pub streams: u32,

    /// Unacknowledged batches allowed per stream before hand-off blocks.
    /// Worst-case memory is about streams * this * 1 MB.
    #[arg(long, default_value_t = 128)]
    pub max_inflight_batches: usize,

    /// Time to cycle through all stream slots; 0s disables recycling.
    #[arg(long, default_value = "0s")]
    pub stream_lifetime: humantime::Duration,

    /// Record encoding; record size and target rate are always JSON-equivalent.
    #[arg(long, value_enum, default_value = "json")]
    pub format: Format,

    /// Text of the payload column. The table schema is the same for both.
    #[arg(long, value_enum, default_value = "random")]
    pub content: Content,

    /// How long to emit, e.g. 90s, 10m, 1h30m.
    #[arg(long, default_value = "5m")]
    pub duration: humantime::Duration,

    /// UTC time at which to start, e.g. 2026-12-29T15:00:00Z, so that several nodes run the
    /// same window. Streams open shortly before. A node ready after this time starts at once
    /// and still stops at start + duration. Without it, the run starts as soon as streams open.
    #[arg(long)]
    pub start_at: Option<humantime::Timestamp>,
}

impl Config {
    pub fn validate(&self) -> Result<()> {
        // These two go into JSON without escaping, so restrict them.
        for (name, value) in [("run-id", &self.run_id), ("node", &self.node)] {
            ensure!(
                !value.is_empty()
                    && value.len() <= 64
                    && value
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)),
                "{name} must be 1-64 characters from [A-Za-z0-9-_.]"
            );
        }
        ensure!(
            self.target_mb_per_min.is_finite() && self.target_mb_per_min > 0.0,
            "target-mb-per-min must be positive"
        );
        ensure!(self.streams > 0, "streams must be at least 1");
        ensure!(
            self.max_inflight_batches > 0,
            "max-inflight-batches must be at least 1"
        );
        ensure!(
            Duration::from(self.duration) >= Duration::from_secs(1),
            "duration must be at least 1s"
        );
        // Also keeps at least one record per batch, since MAX_BATCH_BYTES is 1,000,000.
        ensure!(
            (300..=MAX_BATCH_BYTES).contains(&self.record_size),
            "record-size must be between 300 and 1000000 bytes"
        );
        Ok(())
    }
    /// Records per second for the whole process.
    pub fn records_per_second(&self) -> f64 {
        self.target_mb_per_min * 1_000_000.0 / 60.0 / self.record_size as f64
    }
}
