mod config;
mod generator;
mod logs;
mod metrics;
mod recycle;
mod secrets;
mod stream;
mod worker;

use std::io::IsTerminal;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Result};
use clap::Parser;
use databricks_zerobus_ingest_sdk::ZerobusSdk;
use futures::future::try_join_all;
use tokio::time::Instant;
use tokio::{sync::mpsc, task::JoinSet};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

use config::{
    Config, Format, BATCH_INTERVAL, DEVICES_PER_STREAM, MAX_BATCH_BYTES, METRICS_INTERVAL,
};
use generator::{protobuf_descriptor, Payloads, RecordGenerator};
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

    let start_at = config.start_at.map(SystemTime::from);
    let duration = Duration::from(config.duration);
    if let Some(start_at) = start_at {
        remaining_duration(start_at, duration, SystemTime::now())?;
    }
    let credentials = secrets::load(&config).await?;
    let seed = epoch_us(SystemTime::now()) as u64 ^ u64::from(std::process::id()).rotate_left(32);
    let payloads = Payloads::new(config.content, seed);
    let metrics = Arc::new(Metrics::new());
    let stream_lifetime = Duration::from(config.stream_lifetime);
    let recycling = !stream_lifetime.is_zero();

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
        protobuf: match config.format {
            Format::Json => None,
            Format::Protobuf => Some(protobuf_descriptor()?),
        },
        open_gate: recycling.then(Default::default),
        metrics: metrics.clone(),
    });

    if let Some(start_at) = start_at {
        sleep_until_wall_clock(start_at - OPEN_LEAD).await;
    }
    let streams = try_join_all((0..config.streams).map(|_| opener.open()))
        .await
        .map_err(|error| anyhow!("opening streams: {error}"))?;
    let mut duration = duration;
    if let Some(start_at) = start_at {
        sleep_until_wall_clock(start_at).await;
        duration = remaining_duration(start_at, duration, SystemTime::now())?;
    }

    let total = Schedule {
        start: Instant::now(),
        start_epoch_us: epoch_us(SystemTime::now()),
        duration,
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
    let batch_interval = BATCH_INTERVAL;
    let mut workers = JoinSet::new();
    let mut recycle_slots = Vec::new();
    for (index, open) in (0..config.streams).zip(streams) {
        let replacements = recycling.then(|| {
            let (sender, receiver) = mpsc::channel(1);
            recycle_slots.push(sender);
            receiver
        });
        let worker = Worker {
            index,
            schedule: per_stream,
            // Spread streams across the interval instead of sending in lockstep.
            first_tick_offset: batch_interval.mul_f64(f64::from(index) / f64::from(config.streams)),
            batch_interval,
            max_batch_records: (MAX_BATCH_BYTES / config.record_size) as u64,
            generator: RecordGenerator::new(
                &config.node,
                index,
                &config.run_id,
                config.record_size,
                DEVICES_PER_STREAM,
                payloads.clone(),
                seed.wrapping_add(u64::from(index) + 1),
            ),
            opener: opener.clone(),
            cancel: cancel.clone(),
            format: config.format,
            replacements,
        };
        workers.spawn(worker.run(open));
    }
    let recycler = recycling.then(|| {
        let opener = opener.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move {
            recycle::recycle(&opener, recycle_slots, total, stream_lifetime, cancel).await;
        })
    });

    let mut reporter = Reporter::new(&config);
    let period = METRICS_INTERVAL;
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

    cancel.cancel();
    if let Some(recycler) = recycler {
        if let Err(error) = recycler.await {
            tracing::error!("recycler failed: {error}");
            failure.get_or_insert(anyhow!("recycler failed: {error}"));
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

/// Emitting time left so that the run ends at start_at + duration on every node.
/// A node that is late starts at once instead of shifting its window.
fn remaining_duration(
    start_at: SystemTime,
    duration: Duration,
    now: SystemTime,
) -> Result<Duration> {
    let late = now.duration_since(start_at).unwrap_or_default();
    let remaining = duration.saturating_sub(late);
    if remaining.is_zero() {
        bail!(
            "the run window is over: started at {}, lasted {}",
            humantime::format_rfc3339_seconds(start_at),
            humantime::format_duration(duration)
        );
    }
    if late >= Duration::from_secs(1) {
        tracing::warn!(
            late = %humantime::format_duration(Duration::from_secs(late.as_secs())),
            "ready after the start time; starting now and keeping the common end time"
        );
    }
    Ok(remaining)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_late_node_keeps_the_common_end_time() {
        let start = UNIX_EPOCH + Duration::from_secs(1_000);
        let minute = Duration::from_secs(60);
        let early = start - Duration::from_secs(5);
        assert_eq!(remaining_duration(start, minute, early).unwrap(), minute);
        let late = start + Duration::from_secs(20);
        assert_eq!(
            remaining_duration(start, minute, late).unwrap(),
            Duration::from_secs(40)
        );
        assert!(remaining_duration(start, minute, start + minute).is_err());
    }
}
