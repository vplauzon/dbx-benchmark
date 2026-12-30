use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Result};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{interval_at, Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

use crate::config::Format;
use crate::generator::RecordGenerator;
use crate::recycle::Replacement;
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
    pub format: Format,
    pub replacements: Option<mpsc::Receiver<Replacement>>,
    pub opener: Arc<StreamOpener>,
    pub cancel: CancellationToken,
}

struct Slot<T> {
    active: T,
    next: u64,
}

impl<T> Slot<T> {
    fn take_due(&mut self, due: u64, limit: u64) -> Option<Range<u64>> {
        if self.next >= due {
            return None;
        }
        let start = self.next;
        self.next += (due - start).min(limit);
        Some(start..self.next)
    }

    fn finish_probe(&mut self, candidate: T, acknowledged: bool) -> T {
        if acknowledged {
            std::mem::replace(&mut self.active, candidate)
        } else {
            candidate
        }
    }
}

impl Worker {
    pub async fn run(mut self, open: OpenStream) -> Result<()> {
        let mut slot = Slot {
            active: open,
            next: 0,
        };
        let mut drains = JoinSet::new();
        let result = self.emit(&mut slot, &mut drains).await;
        if let Some(mut replacements) = self.replacements.take() {
            replacements.close();
            if let Ok(replacement) = replacements.try_recv() {
                drains.spawn(replacement.stream.close(self.index));
            }
        }
        slot.active.close(self.index).await;
        while let Some(result) = drains.join_next().await {
            result?;
        }
        result
    }

    async fn emit(&mut self, slot: &mut Slot<OpenStream>, drains: &mut JoinSet<()>) -> Result<()> {
        let schedule = self.schedule;
        let end = schedule.start + schedule.duration;
        let hard_stop = end + self.batch_interval + HAND_OFF_GRACE;
        let mut ticker = interval_at(schedule.start + self.first_tick_offset, self.batch_interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

        'emit: loop {
            tokio::select! {
                _ = ticker.tick() => {}
                _ = self.cancel.cancelled() => break 'emit,
            }
            while let Some(result) = drains.try_join_next() {
                result?;
            }
            let now = Instant::now();
            let due = schedule.due(now);
            while slot.next < due {
                if self.cancel.is_cancelled() || Instant::now() >= hard_stop {
                    break 'emit;
                }
                let sequences = slot
                    .take_due(due, self.max_batch_records)
                    .expect("records are due");
                let mut encoded_bytes = 0;
                let batch = sequences
                    .map(|n| {
                        let (record, bytes) =
                            self.generator
                                .encode(self.format, n, schedule.event_time_us(n));
                        encoded_bytes += bytes as u64;
                        record
                    })
                    .collect();
                let replacement = self
                    .replacements
                    .as_mut()
                    .and_then(|queue| queue.try_recv().ok());
                if let Some(Replacement { stream, done }) = replacement {
                    let probe = async {
                        let offset = stream.send(batch, encoded_bytes).await?.ok_or_else(|| {
                            anyhow!("nonempty probe batch did not return an offset")
                        })?;
                        // Keep the offset tracked while the candidate drains, even if the
                        // run ends before the probe is acknowledged.
                        tokio::select! {
                            result = stream.wait_for_ack(offset) => result?,
                            _ = tokio::time::sleep_until(hard_stop) => bail!("run ended before probe acknowledgment"),
                            _ = self.cancel.cancelled() => bail!("run cancelled before probe acknowledgment"),
                        }
                        Ok::<_, anyhow::Error>(())
                    };
                    let acknowledged = match probe.await {
                        Ok(()) => true,
                        Err(error) => {
                            self.opener.metrics.add_recycle_failure();
                            tracing::warn!(
                                slot = self.index,
                                "replacement probe failed; keeping existing stream: {error}"
                            );
                            false
                        }
                    };
                    if acknowledged {
                        self.opener.metrics.add_recycled();
                    }
                    drains.spawn(slot.finish_probe(stream, acknowledged).drain(self.index));
                    let _ = done.send(());
                    continue;
                }
                match slot.active.send(batch, encoded_bytes).await {
                    Ok(_) => {}
                    Err(error) => {
                        // Lost records are counted, not replayed: a replay would distort
                        // both the offered load and the latency distribution.
                        slot.active.fail_pending();
                        if !error.is_retryable() {
                            return Err(anyhow!("stream {}: {error}", self.index));
                        }
                        tracing::warn!(stream = self.index, "stream lost, reopening: {error}");
                        match self.reopen().await? {
                            Some(replacement) => slot.active = replacement,
                            None => return Ok(()),
                        }
                    }
                }
            }
            if now >= end {
                break;
            }
        }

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
        assert_eq!(
            schedule.due(schedule.start + Duration::from_secs(60)),
            1_000
        );
        assert_eq!(schedule.event_time_us(100), 2_000_000);
    }

    #[test]
    fn the_probe_uses_the_next_due_batch_and_promotion_does_not_restart_the_slot() {
        let mut slot = Slot {
            active: "old",
            next: 0,
        };
        let old = slot.take_due(3, 5).unwrap();
        let probe = slot.take_due(7, 2).unwrap();
        assert_eq!(slot.active, "old"); // the probe has not been acknowledged
        assert_eq!(slot.finish_probe("new", true), "old");
        let new = slot.take_due(7, 5).unwrap();
        assert_eq!(slot.active, "new");
        assert!(slot.take_due(7, 5).is_none());
        assert_eq!(
            old.chain(probe).chain(new).collect::<Vec<_>>(),
            (0..7).collect::<Vec<_>>()
        );
    }

    #[test]
    fn a_failed_probe_keeps_the_old_stream_and_does_not_replay_an_ambiguous_batch() {
        let mut slot = Slot {
            active: "old",
            next: 3,
        };
        assert_eq!(slot.take_due(6, 2), Some(3..5));
        assert_eq!(slot.finish_probe("candidate", false), "candidate");
        assert_eq!(slot.active, "old");
        assert_eq!(slot.take_due(6, 2), Some(5..6));
    }
}
