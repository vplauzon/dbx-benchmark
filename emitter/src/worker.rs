use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use databricks_zerobus_ingest_sdk::JsonString;
use tokio::time::{interval_at, Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

use crate::generator::RecordGenerator;
use crate::stream::{OpenStream, StreamOpener};

/// Extra time to hand off the last due records once the duration is over.
const HAND_OFF_GRACE: Duration = Duration::from_secs(1);
const MAX_REOPEN_BACKOFF: Duration = Duration::from_secs(30);

/// Fixed-rate schedule for one stream. Record N is due at start + N / rate whether or not
/// earlier records were delayed, and that due time becomes its event_time. Any wait in the
/// emitter therefore shows up in end-to-end latency instead of being hidden.
#[derive(Clone, Copy)]
pub struct Schedule {
    pub start: Instant,
    pub start_epoch_us: i64,
    pub duration: Duration,
    pub records_per_second: f64,
}

impl Schedule {
    pub fn due(&self, now: Instant) -> u64 {
        let elapsed = now.saturating_duration_since(self.start).min(self.duration);
        (elapsed.as_secs_f64() * self.records_per_second) as u64
    }

    fn event_time_us(&self, sequence: u64) -> i64 {
        self.start_epoch_us + (sequence as f64 / self.records_per_second * 1_000_000.0) as i64
    }
}

pub struct Worker {
    pub index: u32,
    pub schedule: Schedule,
    pub first_tick_offset: Duration,
    pub batch_interval: Duration,
    pub max_batch_records: u64,
    pub generator: RecordGenerator,
    pub opener: Arc<StreamOpener>,
    pub cancel: CancellationToken,
}

impl Worker {
    pub async fn run(mut self, mut open: OpenStream) -> Result<()> {
        let schedule = self.schedule;
        let end = schedule.start + schedule.duration;
        let hard_stop = end + self.batch_interval + HAND_OFF_GRACE;
        let mut ticker = interval_at(
            schedule.start + self.first_tick_offset,
            self.batch_interval,
        );
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

        let mut next: u64 = 0;
        'emit: loop {
            tokio::select! {
                _ = ticker.tick() => {}
                _ = self.cancel.cancelled() => break 'emit,
            }
            let now = Instant::now();
            let due = schedule.due(now);
            while next < due {
                if self.cancel.is_cancelled() || Instant::now() >= hard_stop {
                    break 'emit;
                }
                let count = (due - next).min(self.max_batch_records);
                let batch: Vec<JsonString> = (next..next + count)
                    .map(|n| JsonString(self.generator.record(n, schedule.event_time_us(n))))
                    .collect();
                next += count;

                // Blocks when max_inflight_batches is reached: that wait is part of ack latency.
                let handed_off = Instant::now();
                match open.stream.ingest_records_offset(batch).await {
                    Ok(Some(offset)) => {
                        self.opener.metrics.add_sent(count);
                        open.tracker.register(offset, count, handed_off);
                    }
                    Ok(None) => {}
                    Err(error) => {
                        // Lost records are counted, not replayed: a replay would distort
                        // both the offered load and the latency distribution.
                        self.opener.metrics.add_sent(count);
                        self.opener.metrics.add_failed(count);
                        open.tracker.fail_pending();
                        if !error.is_retryable() {
                            return Err(anyhow!("stream {}: {error}", self.index));
                        }
                        tracing::warn!(stream = self.index, "stream lost, reopening: {error}");
                        match self.reopen().await? {
                            Some(replacement) => open = replacement,
                            None => return Ok(()),
                        }
                    }
                }
            }
            if now >= end {
                break;
            }
        }

        if let Err(error) = open.stream.close().await {
            tracing::warn!(stream = self.index, "close failed: {error}");
        }
        let unacked = open.tracker.fail_pending();
        let stats = open.stream.stats();
        tracing::info!(
            stream = self.index,
            unacked,
            sdk_reconnects = %stats.reconnects,
            "stream closed"
        );
        Ok(())
    }

    /// Returns None when the run ends or is cancelled before a stream could be opened.
    async fn reopen(&self) -> Result<Option<OpenStream>> {
        let end = self.schedule.start + self.schedule.duration;
        let mut backoff = Duration::from_secs(1);
        loop {
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = self.cancel.cancelled() => return Ok(None),
            }
            if Instant::now() >= end {
                return Ok(None);
            }
            match self.opener.open().await {
                Ok(open) => {
                    self.opener.metrics.add_reopened();
                    return Ok(Some(open));
                }
                Err(error) if error.is_retryable() => {
                    tracing::warn!(stream = self.index, "reopen failed: {error}");
                    backoff = (backoff * 2).min(MAX_REOPEN_BACKOFF);
                }
                Err(error) => return Err(anyhow!("stream {}: {error}", self.index)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schedule_stops_at_the_duration_and_spaces_event_times() {
        let schedule = Schedule {
            start: Instant::now(),
            start_epoch_us: 1_000_000,
            duration: Duration::from_secs(10),
            records_per_second: 100.0,
        };
        assert_eq!(schedule.due(schedule.start), 0);
        assert_eq!(schedule.due(schedule.start + Duration::from_secs(5)), 500);
        assert_eq!(schedule.due(schedule.start + Duration::from_secs(60)), 1_000);
        assert_eq!(schedule.event_time_us(100), 2_000_000);
    }
}
