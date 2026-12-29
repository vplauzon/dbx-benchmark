mod config;
mod generator;
mod metrics;
mod secrets;
mod stream;
mod worker;

use std::io::IsTerminal;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Result};
use clap::Parser;
use databricks_zerobus_ingest_sdk::ZerobusSdk;
use futures::future::try_join_all;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

use config::Config;
use generator::{payload_pool, RecordGenerator};
use metrics::{Metrics, Reporter};
use stream::StreamOpener;
use worker::{Schedule, Worker};

/// Streams are opened this long before an aligned start.
const OPEN_LEAD: Duration = Duration::from_secs(10);

#[tokio::main]
async fn main() -> Result<()> {
    // Logs go to stderr; stdout carries only metrics lines.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = Config::parse();
    config.validate()?;

    let start_at = config
        .start_at_epoch
        .map(|seconds| UNIX_EPOCH + Duration::from_secs(seconds));
    let credentials = secrets::load(&config).await?;
    let seed = epoch_us(SystemTime::now()) as u64 ^ u64::from(std::process::id()).rotate_left(32);
    let pool = payload_pool(seed);
    let metrics = Arc::new(Metrics::new());

    let sdk = ZerobusSdk::builder()
        .endpoint(config.endpoint.as_str())
        .unity_catalog_url(config.workspace_url.as_str())
        .application_name(concat!("dbx-emitter/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|error| anyhow!("creating the Zerobus client: {error}"))?;
    let opener = Arc::new(StreamOpener {
        sdk,
        credentials,
        table: config.table.clone(),
        max_inflight_batches: config.max_inflight_batches,
        metrics: metrics.clone(),
    });

    if let Some(start_at) = start_at {
        sleep_until_wall_clock(start_at - OPEN_LEAD).await;
    }
    let streams = try_join_all((0..config.streams).map(|_| opener.open()))
        .await
        .map_err(|error| anyhow!("opening streams: {error}"))?;
    if let Some(start_at) = start_at {
        if SystemTime::now() > start_at {
            tracing::warn!("ready after the requested start time; starting now");
        }
        sleep_until_wall_clock(start_at).await;
    }

    let total = Schedule {
        start: Instant::now(),
        start_epoch_us: epoch_us(SystemTime::now()),
        duration: Duration::from_secs(config.duration_seconds),
        records_per_second: config.records_per_second(),
    };
    let per_stream = Schedule {
        records_per_second: total.records_per_second / f64::from(config.streams),
        ..total
    };
    tracing::info!(
        run_id = %config.run_id,
        streams = config.streams,
        records_per_second = total.records_per_second,
        "starting"
    );

    let cancel = CancellationToken::new();
    let batch_interval = Duration::from_millis(config.batch_interval_ms);
    let mut workers = JoinSet::new();
    for (index, open) in (0..config.streams).zip(streams) {
        let worker = Worker {
            index,
            schedule: per_stream,
            // Spread streams across the interval instead of sending in lockstep.
            first_tick_offset: batch_interval
                .mul_f64(f64::from(index) / f64::from(config.streams)),
            batch_interval,
            max_batch_records: (config.max_batch_bytes / config.record_size) as u64,
            generator: RecordGenerator::new(
                &config.node,
                index,
                &config.run_id,
                config.record_size,
                config.devices_per_stream,
                pool.clone(),
                seed.wrapping_add(u64::from(index) + 1),
            ),
            opener: opener.clone(),
            cancel: cancel.clone(),
        };
        workers.spawn(worker.run(open));
    }

    let mut reporter = Reporter::new(&config);
    let period = Duration::from_secs(config.metrics_interval_seconds);
    let mut ticker = tokio::time::interval_at(total.start + period, period);
    let mut last_report = total.start;
    let mut failure = None;
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let now = Instant::now();
                reporter.interval(&metrics, now - last_report, total.due(now));
                last_report = now;
            }
            _ = tokio::signal::ctrl_c(), if !cancel.is_cancelled() => {
                tracing::info!("interrupted, closing streams");
                cancel.cancel();
            }
            finished = workers.join_next() => match finished {
                None => break,
                Some(Ok(Ok(()))) => {}
                Some(Ok(Err(error))) => {
                    tracing::error!("{error:#}");
                    failure.get_or_insert(error);
                    cancel.cancel();
                }
                Some(Err(error)) => {
                    tracing::error!("worker panicked: {error}");
                    failure.get_or_insert(anyhow!("worker panicked: {error}"));
                    cancel.cancel();
                }
            },
        }
    }

    // Throughput over the whole run, including the time taken to drain the last acks.
    let now = Instant::now();
    reporter.summary(&metrics, now - total.start, total.due(now));
    match failure {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn epoch_us(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .expect("the clock is after 1970")
        .as_micros() as i64
}

async fn sleep_until_wall_clock(target: SystemTime) {
    if let Ok(wait) = target.duration_since(SystemTime::now()) {
        tokio::time::sleep(wait).await;
    }
}
