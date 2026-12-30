use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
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

#[derive(Clone, Copy, Debug, PartialEq)]
enum ProbeOutcome {
    /// The candidate acknowledged the batch: it becomes the slot's stream.
    Acknowledged,
    /// The run ended before the ack. The batch stays tracked on the draining candidate.
    InFlight,
    /// The SDK rejected the batch or failed its ack: the old stream sends the same records.
    Failed,
}

impl<T> Slot<T> {
    /// The next batch of due records, without consuming it.
    fn next_batch(&self, due: u64, limit: u64) -> Option<Range<u64>> {
        (self.next < due).then(|| self.next..self.next + (due - self.next).min(limit))
    }

    fn commit(&mut self, batch: &Range<u64>) {
        debug_assert_eq!(batch.start, self.next);
        self.next = batch.end;
    }

    #[cfg(test)]
    fn take_due(&mut self, due: u64, limit: u64) -> Option<Range<u64>> {
        let batch = self.next_batch(due, limit)?;
        self.commit(&batch);
        Some(batch)
    }

    /// Settles a probe of `batch` on `candidate`. Returns the stream to retire.
    fn finish_probe(&mut self, candidate: T, batch: &Range<u64>, outcome: ProbeOutcome) -> T {
        match outcome {
            ProbeOutcome::Acknowledged => {
                self.commit(batch);
                std::mem::replace(&mut self.active, candidate)
            }
            ProbeOutcome::InFlight => {
                self.commit(batch);
                candidate
            }
            ProbeOutcome::Failed => candidate,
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
                    .next_batch(due, self.max_batch_records)
                    .expect("records are due");
                let records = sequences.end - sequences.start;
                let mut encoded_bytes = 0;
                let batch = sequences
                    .clone()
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
                    let handed_off = Instant::now();
                    let outcome = match stream.send_untracked(batch).await {
                        Ok(Some(offset)) => tokio::select! {
                            result = stream.wait_for_ack(offset) => match result {
                                Ok(()) => {
                                    stream.track(offset, records, encoded_bytes, handed_off);
                                    Ok(ProbeOutcome::Acknowledged)
                                }
                                Err(error) => Err(anyhow!("probe not acknowledged: {error}")),
                            },
                            _ = tokio::time::sleep_until(hard_stop) => {
                                stream.track(offset, records, encoded_bytes, handed_off);
                                Ok(ProbeOutcome::InFlight)
                            }
                            _ = self.cancel.cancelled() => {
                                stream.track(offset, records, encoded_bytes, handed_off);
                                Ok(ProbeOutcome::InFlight)
                            }
                        },
                        Ok(None) => Err(anyhow!("nonempty probe batch did not return an offset")),
                        Err(error) => Err(anyhow!("probe rejected: {error}")),
                    };
                    let outcome = outcome.unwrap_or_else(|error| {
                        tracing::warn!(
                            slot = self.index,
                            "replacement probe failed; the existing stream resends its records: {error}"
                        );
                        ProbeOutcome::Failed
                    });
                    if outcome == ProbeOutcome::Acknowledged {
                        self.opener.metrics.add_recycled();
                    } else {
                        self.opener.metrics.add_recycle_failure();
                    }
                    let retired = slot.finish_probe(stream, &sequences, outcome);
                    drains.spawn(retired.drain(self.index));
                    let _ = done.send(());
                    continue;
                }
                slot.commit(&sequences);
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

    /// Runs a slot through a sequence of probes and returns, in order, every sequence number
    /// that reaches a stream which keeps it (old stream, promoted or draining candidate).
    fn handover(outcomes: &[ProbeOutcome]) -> (Vec<u64>, &'static str) {
        let names = ["s0", "s1", "s2", "s3", "s4"];
        let mut slot = Slot {
            active: names[0],
            next: 0,
        };
        let mut delivered = Vec::new();
        let mut due = 0;
        for (i, &outcome) in outcomes.iter().enumerate() {
            due += 5;
            delivered.extend(slot.take_due(due, 3).unwrap());
            due += 5;
            let probe = slot.next_batch(due, 3).unwrap();
            if outcome != ProbeOutcome::Failed {
                // Acknowledged on the candidate, or still tracked there while it drains.
                delivered.extend(probe.clone());
            }
            slot.finish_probe(names[i + 1], &probe, outcome);
            while let Some(batch) = slot.take_due(due, 3) {
                delivered.extend(batch);
            }
        }
        (delivered, slot.active)
    }

    #[test]
    fn every_sequence_number_is_sent_exactly_once_whatever_the_probe_outcome() {
        use ProbeOutcome::*;
        let outcomes = [Acknowledged, Failed, InFlight, Failed];
        let (delivered, active) = handover(&outcomes);
        let expected = (0..10 * outcomes.len() as u64).collect::<Vec<_>>();
        assert_eq!(delivered, expected); // in order: no gap, no duplicate
        assert_eq!(active, "s1"); // only the acknowledged probe promoted its stream
    }

    #[test]
    fn a_failed_probe_leaves_its_records_to_the_old_stream() {
        let mut slot = Slot {
            active: "old",
            next: 3,
        };
        let probe = slot.next_batch(6, 2).unwrap();
        assert_eq!(probe, 3..5);
        assert_eq!(
            slot.finish_probe("candidate", &probe, ProbeOutcome::Failed),
            "candidate"
        );
        assert_eq!(slot.active, "old");
        assert_eq!(slot.take_due(6, 5), Some(3..6));
    }

    #[test]
    fn an_acknowledged_probe_promotes_the_candidate_without_restarting_the_slot() {
        let mut slot = Slot {
            active: "old",
            next: 0,
        };
        assert_eq!(slot.take_due(3, 5), Some(0..3));
        let probe = slot.next_batch(7, 2).unwrap();
        assert_eq!(
            slot.finish_probe("new", &probe, ProbeOutcome::Acknowledged),
            "old"
        );
        assert_eq!(slot.active, "new");
        assert_eq!(slot.take_due(7, 5), Some(5..7));
    }
}
