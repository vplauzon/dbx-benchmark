use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio::time::{interval_at, sleep_until, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

use crate::stream::{OpenStream, StreamOpener};
use crate::worker::Schedule;

const RECYCLE_CUTOFF: Duration = Duration::from_secs(30);

pub struct Replacement {
    pub stream: OpenStream,
    pub done: oneshot::Sender<()>,
}

pub async fn recycle(
    opener: &StreamOpener,
    slots: Vec<mpsc::Sender<Replacement>>,
    schedule: Schedule,
    lifetime: Duration,
    cancel: CancellationToken,
) {
    let interval = (lifetime / slots.len() as u32).max(Duration::from_nanos(1));
    if interval >= schedule.duration.saturating_sub(RECYCLE_CUTOFF) {
        return;
    }
    let end = schedule.start + schedule.duration;
    let cutoff = end - RECYCLE_CUTOFF;
    let mut ticks = interval_at(schedule.start + interval, interval);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    for (slot, sender) in slots.iter().enumerate().cycle() {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            _ = sleep_until(cutoff) => return,
            _ = ticks.tick() => {}
        }
        let opened = tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            _ = sleep_until(end) => return,
            result = opener.open_before(Some(cutoff)) => result,
        };
        let stream = match opened {
            Ok(Some(stream)) => stream,
            Ok(None) => return,
            Err(error) => {
                opener.metrics.add_recycle_failure();
                tracing::warn!(
                    slot,
                    "replacement open failed; keeping existing stream: {error}"
                );
                continue;
            }
        };
        let (done, completion) = oneshot::channel();
        if let Err(error) = sender.try_send(Replacement { stream, done }) {
            error.into_inner().stream.close(slot as u32).await;
            tracing::debug!(slot, "slot no longer accepts a replacement");
            return;
        }
        // A single replacement can be opening or probing, but drains do not hold this turn.
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = sleep_until(cutoff) => return,
            result = completion => if result.is_err() { return; },
        }
    }
}
