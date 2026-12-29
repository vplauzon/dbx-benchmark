use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

use hdrhistogram::Histogram;
use serde::Serialize;

fn new_histogram() -> Histogram<u64> {
    // 1 us to 10 minutes, 3 significant digits.
    Histogram::new_with_bounds(1, 600_000_000, 3).expect("constant bounds are valid")
}

pub struct Metrics {
    sent: AtomicU64,
    acked: AtomicU64,
    failed: AtomicU64,
    reopened: AtomicU64,
    ack_latency_us: Mutex<Histogram<u64>>,
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            sent: AtomicU64::new(0),
            acked: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            reopened: AtomicU64::new(0),
            ack_latency_us: Mutex::new(new_histogram()),
        }
    }

    pub fn add_sent(&self, records: u64) {
        self.sent.fetch_add(records, Relaxed);
    }

    pub fn add_acked(&self, records: u64, latency: Duration) {
        self.acked.fetch_add(records, Relaxed);
        self.ack_latency_us
            .lock()
            .unwrap()
            .saturating_record_n(latency.as_micros() as u64, records);
    }

    pub fn add_failed(&self, records: u64) {
        self.failed.fetch_add(records, Relaxed);
    }

    pub fn add_reopened(&self) {
        self.reopened.fetch_add(1, Relaxed);
    }
}

#[derive(Clone, Copy, Default)]
struct Counters {
    sent: u64,
    acked: u64,
    failed: u64,
    reopened: u64,
}

/// One JSON line on stdout. Counts cover the line's own period, except `lag_records`.
#[derive(Serialize)]
struct Line<'a> {
    timestamp: String,
    kind: &'a str,
    run_id: &'a str,
    node: &'a str,
    streams: u32,
    max_inflight_batches: usize,
    record_size: usize,
    target_mb_per_min: f64,
    period_seconds: f64,
    sent_records: u64,
    acked_records: u64,
    acked_bytes: u64,
    acked_mb_per_min: f64,
    failed_records: u64,
    streams_reopened: u64,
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
    max_inflight_batches: usize,
    record_size: usize,
    target_mb_per_min: f64,
    previous: Counters,
    total_latency: Histogram<u64>,
}

impl Reporter {
    pub fn new(config: &crate::config::Config) -> Self {
        Self {
            run_id: config.run_id.clone(),
            node: config.node.clone(),
            streams: config.streams,
            max_inflight_batches: config.max_inflight_batches,
            record_size: config.record_size,
            target_mb_per_min: config.target_mb_per_min,
            previous: Counters::default(),
            total_latency: new_histogram(),
        }
    }

    pub fn interval(&mut self, metrics: &Metrics, period: Duration, due_records: u64) {
        let latency = self.take_latency(metrics);
        let now = read(metrics);
        let before = self.previous;
        self.previous = now;
        let delta = Counters {
            sent: now.sent - before.sent,
            acked: now.acked - before.acked,
            failed: now.failed - before.failed,
            reopened: now.reopened - before.reopened,
        };
        self.print(
            "interval",
            delta,
            period,
            lag(due_records, now.sent),
            &latency,
        );
    }

    pub fn summary(&mut self, metrics: &Metrics, period: Duration, due_records: u64) {
        self.take_latency(metrics);
        let now = read(metrics);
        self.print(
            "summary",
            now,
            period,
            lag(due_records, now.sent),
            &self.total_latency,
        );
    }

    fn take_latency(&mut self, metrics: &Metrics) -> Histogram<u64> {
        let latency = std::mem::replace(
            &mut *metrics.ack_latency_us.lock().unwrap(),
            new_histogram(),
        );
        self.total_latency
            .add(&latency)
            .expect("histograms share the same bounds");
        latency
    }

    fn print(
        &self,
        kind: &str,
        counts: Counters,
        period: Duration,
        lag_records: u64,
        latency: &Histogram<u64>,
    ) {
        let acked_bytes = counts.acked * self.record_size as u64;
        let quantile_ms = |q: f64| latency.value_at_quantile(q) as f64 / 1_000.0;
        let line = Line {
            timestamp: humantime::format_rfc3339_millis(SystemTime::now()).to_string(),
            kind,
            run_id: &self.run_id,
            node: &self.node,
            streams: self.streams,
            max_inflight_batches: self.max_inflight_batches,
            record_size: self.record_size,
            target_mb_per_min: self.target_mb_per_min,
            period_seconds: period.as_secs_f64(),
            sent_records: counts.sent,
            acked_records: counts.acked,
            acked_bytes,
            acked_mb_per_min: acked_bytes as f64
                / 1_000_000.0
                / (period.as_secs_f64().max(0.001) / 60.0),
            failed_records: counts.failed,
            streams_reopened: counts.reopened,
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

fn read(metrics: &Metrics) -> Counters {
    Counters {
        sent: metrics.sent.load(Relaxed),
        acked: metrics.acked.load(Relaxed),
        failed: metrics.failed.load(Relaxed),
        reopened: metrics.reopened.load(Relaxed),
    }
}

fn lag(due: u64, sent: u64) -> u64 {
    due.saturating_sub(sent)
}
