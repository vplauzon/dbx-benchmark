use std::time::Duration;

use anyhow::{ensure, Result};
use clap::Parser;

/// Open-loop load generator for Databricks Zerobus Ingest.
///
/// 1 MB = 1,000,000 bytes. Sizes are serialized JSON record bytes.
#[derive(Parser, Clone)]
#[command(version)]
pub struct Config {
    /// Zerobus endpoint, e.g. <workspace-id>.zerobus.<region>.azuredatabricks.net
    #[arg(long, env = "ZEROBUS_ENDPOINT")]
    pub endpoint: String,

    /// Workspace URL, e.g. https://adb-<id>.<n>.azuredatabricks.net
    #[arg(long, env = "DATABRICKS_WORKSPACE_URL")]
    pub workspace_url: String,

    /// Fully qualified table: catalog.schema.table
    #[arg(long, env = "ZEROBUS_TABLE")]
    pub table: String,

    /// Service principal client ID used to authenticate to Zerobus.
    #[arg(long, env = "ZEROBUS_CLIENT_ID")]
    pub client_id: Option<String>,

    /// Service principal client secret used to authenticate to Zerobus.
    #[arg(long, env = "ZEROBUS_CLIENT_SECRET", hide_env_values = true)]
    pub client_secret: Option<String>,

    /// Key Vault URL. Ignored when --client-id and --client-secret are both set.
    #[arg(long, env = "KEY_VAULT_URL")]
    pub key_vault_url: Option<String>,

    /// Client ID of the user-assigned managed identity used to read Key Vault.
    #[arg(long, env = "MANAGED_IDENTITY_CLIENT_ID")]
    pub managed_identity_client_id: Option<String>,

    /// Run identifier. Written to the event_type column so SQL can isolate a run.
    #[arg(long, env = "RUN_ID")]
    pub run_id: String,

    /// Node name, used in metrics and as the device_id prefix.
    #[arg(long, env = "NODE_NAME")]
    pub node: String,

    /// Target for THIS process, in MB per minute.
    #[arg(long, env = "TARGET_MB_PER_MIN")]
    pub target_mb_per_min: f64,

    /// Serialized size of each JSON record, in bytes.
    #[arg(long, env = "RECORD_SIZE", default_value_t = 1_000)]
    pub record_size: usize,

    /// Number of concurrent Zerobus streams in this process.
    #[arg(long, env = "STREAMS", default_value_t = 1)]
    pub streams: u32,

    /// How long to emit, e.g. 90s, 10m, 1h30m.
    #[arg(long, env = "DURATION", default_value = "5m")]
    pub duration: humantime::Duration,

    /// UTC time at which to start, e.g. 2026-12-29T15:00:00Z, so that several nodes run the
    /// same window. Streams open shortly before. A node ready after this time starts at once
    /// and still stops at start + duration. Without it, the run starts as soon as streams open.
    #[arg(long, env = "START_AT")]
    pub start_at: Option<humantime::Timestamp>,

    /// How often each stream hands off the records that have become due.
    #[arg(long, env = "BATCH_INTERVAL_MS", default_value_t = 100)]
    pub batch_interval_ms: u64,

    /// Upper bound on one batch, in bytes (server limit is 10 MiB).
    #[arg(long, env = "MAX_BATCH_BYTES", default_value_t = 1_000_000)]
    pub max_batch_bytes: usize,

    /// Unacknowledged batches allowed per stream before hand-off blocks.
    /// Worst-case memory is about streams * this * max_batch_bytes.
    #[arg(long, env = "MAX_INFLIGHT_BATCHES", default_value_t = 128)]
    pub max_inflight_batches: usize,

    /// Distinct device_id values per stream.
    #[arg(long, env = "DEVICES_PER_STREAM", default_value_t = 1_000)]
    pub devices_per_stream: u64,

    /// Seconds between metrics lines.
    #[arg(long, env = "METRICS_INTERVAL_SECONDS", default_value_t = 10)]
    pub metrics_interval_seconds: u64,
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
            Duration::from(self.duration) >= Duration::from_secs(1),
            "duration must be at least 1s"
        );
        ensure!(
            self.batch_interval_ms > 0,
            "batch-interval-ms must be at least 1"
        );
        ensure!(
            self.max_inflight_batches > 0,
            "max-inflight-batches must be at least 1"
        );
        ensure!(
            self.devices_per_stream > 0,
            "devices-per-stream must be at least 1"
        );
        ensure!(
            self.metrics_interval_seconds > 0,
            "metrics-interval-seconds must be at least 1"
        );
        ensure!(
            (300..=1_000_000).contains(&self.record_size),
            "record-size must be between 300 and 1000000 bytes"
        );
        ensure!(
            (self.record_size..=10_000_000).contains(&self.max_batch_bytes),
            "max-batch-bytes must be between record-size and 10000000"
        );
        Ok(())
    }

    /// Records per second for the whole process.
    pub fn records_per_second(&self) -> f64 {
        self.target_mb_per_min * 1_000_000.0 / 60.0 / self.record_size as f64
    }
}
