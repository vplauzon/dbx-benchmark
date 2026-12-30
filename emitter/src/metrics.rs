use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

use databricks_zerobus_ingest_sdk::StreamStatsReader;
use hdrhistogram::Histogram;
use serde::Serialize;

use crate::config::{Content, Format};

fn new_histogram() -> Histogram<u64> {
    // 1 us to 10 minutes, 3 significant digits.
    Histogram::new_with_bounds(1, 600_000_000, 3).expect("constant bounds are valid")
}

pub struct Metrics {
    sent: AtomicU64,
    failed: AtomicU64,
    reopened: AtomicU64,
    recycled: AtomicU64,
    recycle_failures: AtomicU64,
    streams: Mutex<Streams>,
    acks: Mutex<Acks>,
    first_ack_us: Mutex<Histogram<u64>>,
}

struct Acks {
    records: u64,
    encoded_bytes: u64,
    latency: Histogram<u64>,
}

#[derive(Default)]
struct Streams {
    next_id: u64,
    live: BTreeMap<u64, StreamStatsReader>,
    closed_reconnects: u64,
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            sent: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            reopened: AtomicU64::new(0),
            recycled: AtomicU64::new(0),
            recycle_failures: AtomicU64::new(0),
            streams: Mutex::new(Streams::default()),
            acks: Mutex::new(Acks {
                records: 0,
                encoded_bytes: 0,
                latency: new_histogram(),
            }),
            first_ack_us: Mutex::new(new_histogram()),
        }
    }

    pub fn add_sent(&self, records: u64) {
        self.sent.fetch_add(records, Relaxed);
    }

    pub fn add_acked(&self, records: u64, encoded_bytes: u64, latency: Duration) {
        let mut acks = self.acks.lock().unwrap();
        acks.records += records;
        acks.encoded_bytes += encoded_bytes;
        acks.latency
            .saturating_record_n(latency.as_micros() as u64, records);
    }

    pub fn first_ack(&self, latency: Duration) {
        self.first_ack_us
            .lock()
            .unwrap()
            .saturating_record(latency.as_micros() as u64);
    }

    pub fn add_failed(&self, records: u64) {
        self.failed.fetch_add(records, Relaxed);
    }

    pub fn add_reopened(&self) {
        self.reopened.fetch_add(1, Relaxed);
    }

    pub fn stream_opened(&self, reader: StreamStatsReader) -> u64 {
        let mut streams = self.streams.lock().unwrap();
        let id = streams.next_id;
        streams.next_id += 1;
        streams.live.insert(id, reader);
        id
    }

    pub fn stream_closed(&self, id: u64) {
        let mut streams = self.streams.lock().unwrap();
        let reader = streams
            .live
            .remove(&id)
            .expect("stream is registered until drop");
        streams.closed_reconnects += reader.stats().reconnects;
    }

    fn stream_counts(&self) -> (u64, u64) {
        let streams = self.streams.lock().unwrap();
        let live_reconnects: u64 = streams
            .live
            .values()
            .map(|reader| reader.stats().reconnects)
            .sum();
        (
            streams.live.len() as u64,
            streams.closed_reconnects + live_reconnects,
        )
    }

    pub fn add_recycled(&self) {
        self.recycled.fetch_add(1, Relaxed);
    }

    pub fn add_recycle_failure(&self) {
        self.recycle_failures.fetch_add(1, Relaxed);
    }
}

#[derive(Clone, Copy, Default)]
struct Counters {
    sent: u64,
    acked: u64,
    acked_encoded_bytes: u64,
    failed: u64,
    reopened: u64,
    recycled: u64,
    recycle_failures: u64,
    sdk_reconnects: u64,
    open_streams: u64,
}

/// One JSON line on stdout. Counts cover the line's own period, except `lag_records`.
#[derive(Serialize)]
struct Line<'a> {
    timestamp: String,
    kind: &'a str,
    run_id: &'a str,
    node: &'a str,
    streams: u32,
    open_streams: u64,
    format: Format,
    content: Content,
    max_inflight_batches: usize,
    record_size: usize,
    target_mb_per_min: f64,
    period_seconds: f64,
    sent_records: u64,
    acked_records: u64,
    acked_bytes: u64,
    acked_encoded_bytes: u64,
    acked_mb_per_min: f64,
    failed_records: u64,
    streams_reopened: u64,
    streams_recycled: u64,
    recycle_failures: u64,
    sdk_reconnects: u64,
    open_to_first_ack_samples: u64,
    open_to_first_ack_ms_p50: Option<f64>,
    open_to_first_ack_ms_p95: Option<f64>,
    open_to_first_ack_ms_p99: Option<f64>,
    /// Records due by now but not yet handed to the SDK. Growth means the target is not met.
    lag_records: u64,
    ack_ms_p50: f64,
    ack_ms_p95: f64,
    ack_ms_p99: f64,
    ack_ms_max: f64,
}

pub struct Reporter {
    run_id: String,
    node: String,
    streams: u32,
    format: Format,
    content: Content,
    max_inflight_batches: usize,
    record_size: usize,
    target_mb_per_min: f64,
    previous: Counters,
    total_latency: Histogram<u64>,
    total_first_ack: Histogram<u64>,
}

impl Reporter {
    pub fn new(config: &crate::config::Config) -> Self {
        Self {
            run_id: config.run_id.clone(),
            node: config.node.clone(),
            streams: config.streams,
            format: config.format,
            content: config.content,
            max_inflight_batches: config.max_inflight_batches,
            record_size: config.record_size,
            target_mb_per_min: config.target_mb_per_min,
            previous: Counters::default(),
            total_latency: new_histogram(),
            total_first_ack: new_histogram(),
        }
    }

    pub fn interval(&mut self, metrics: &Metrics, period: Duration, due_records: u64) {
        let (now, latency, first_ack) = self.sample(metrics);
        let before = self.previous;
        self.previous = now;
        let delta = Counters {
            sent: now.sent - before.sent,
            acked: now.acked - before.acked,
            acked_encoded_bytes: now.acked_encoded_bytes - before.acked_encoded_bytes,
            failed: now.failed - before.failed,
            reopened: now.reopened - before.reopened,
            recycled: now.recycled - before.recycled,
            recycle_failures: now.recycle_failures - before.recycle_failures,
            sdk_reconnects: now.sdk_reconnects - before.sdk_reconnects,
            open_streams: now.open_streams,
        };
        self.print(
            "interval",
            delta,
            period,
            lag(due_records, now.sent),
            (&latency, &first_ack),
        );
    }

    pub fn summary(&mut self, metrics: &Metrics, period: Duration, due_records: u64) {
        let (now, _, _) = self.sample(metrics);
        self.print(
            "summary",
            now,
            period,
            lag(due_records, now.sent),
            (&self.total_latency, &self.total_first_ack),
        );
    }

    fn sample(&mut self, metrics: &Metrics) -> (Counters, Histogram<u64>, Histogram<u64>) {
        let (open_streams, sdk_reconnects) = metrics.stream_counts();
        let (now, latency) = {
            let mut acks = metrics.acks.lock().unwrap();
            let now = Counters {
                sent: metrics.sent.load(Relaxed),
                acked: acks.records,
                acked_encoded_bytes: acks.encoded_bytes,
                failed: metrics.failed.load(Relaxed),
                reopened: metrics.reopened.load(Relaxed),
                recycled: metrics.recycled.load(Relaxed),
                recycle_failures: metrics.recycle_failures.load(Relaxed),
                sdk_reconnects,
                open_streams,
            };
            (now, std::mem::replace(&mut acks.latency, new_histogram()))
        };
        let first_ack =
            std::mem::replace(&mut *metrics.first_ack_us.lock().unwrap(), new_histogram());
        self.total_latency
            .add(&latency)
            .expect("histograms share the same bounds");
        self.total_first_ack
            .add(&first_ack)
            .expect("histograms share the same bounds");
        (now, latency, first_ack)
    }

    fn print(
        &self,
        kind: &str,
        counts: Counters,
        period: Duration,
        lag_records: u64,
        (latency, first_ack): (&Histogram<u64>, &Histogram<u64>),
    ) {
        let acked_bytes = counts.acked * self.record_size as u64;
        let quantile_ms = |q: f64| latency.value_at_quantile(q) as f64 / 1_000.0;
        let first_ack_ms = |q: f64| {
            (!first_ack.is_empty()).then(|| first_ack.value_at_quantile(q) as f64 / 1_000.0)
        };
        let line = Line {
            timestamp: humantime::format_rfc3339_millis(SystemTime::now()).to_string(),
            kind,
            run_id: &self.run_id,
            node: &self.node,
            streams: self.streams,
            open_streams: counts.open_streams,
            format: self.format,
            content: self.content,
            max_inflight_batches: self.max_inflight_batches,
            record_size: self.record_size,
            target_mb_per_min: self.target_mb_per_min,
            period_seconds: period.as_secs_f64(),
            sent_records: counts.sent,
            acked_records: counts.acked,
            acked_bytes,
            acked_encoded_bytes: counts.acked_encoded_bytes,
            acked_mb_per_min: acked_bytes as f64
                / 1_000_000.0
                / (period.as_secs_f64().max(0.001) / 60.0),
            failed_records: counts.failed,
            streams_reopened: counts.reopened,
            streams_recycled: counts.recycled,
            recycle_failures: counts.recycle_failures,
            sdk_reconnects: counts.sdk_reconnects,
            open_to_first_ack_samples: first_ack.len(),
            open_to_first_ack_ms_p50: first_ack_ms(0.50),
            open_to_first_ack_ms_p95: first_ack_ms(0.95),
            open_to_first_ack_ms_p99: first_ack_ms(0.99),
            lag_records,
            ack_ms_p50: quantile_ms(0.50),
            ack_ms_p95: quantile_ms(0.95),
            ack_ms_p99: quantile_ms(0.99),
            ack_ms_max: latency.max() as f64 / 1_000.0,
        };
        println!(
            "{}",
            serde_json::to_string(&line).expect("metrics always serialize")
        );
    }
}

fn lag(due: u64, sent: u64) -> u64 {
    due.saturating_sub(sent)
}
