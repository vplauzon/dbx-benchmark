use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use databricks_zerobus_ingest_sdk::{
    AckCallback, OffsetId, ZerobusError, ZerobusSdk, ZerobusStream,
};
use tokio::time::Instant;

use crate::metrics::Metrics;
use crate::secrets::Credentials;

struct Pending {
    records: u64,
    handed_off: Instant,
}

#[derive(Default)]
struct AckState {
    acked_through: Option<OffsetId>,
    pending: BTreeMap<OffsetId, Pending>,
}

/// Matches acknowledgments to batches for one stream instance.
///
/// Offsets restart with each stream, so every stream gets its own tracker. An ack can
/// arrive before `register` runs, hence the `acked_through` watermark.
pub struct AckTracker {
    state: Mutex<AckState>,
    metrics: Arc<Metrics>,
}

impl AckTracker {
    pub fn new(metrics: Arc<Metrics>) -> Self {
        Self {
            state: Mutex::new(AckState::default()),
            metrics,
        }
    }

    pub fn register(&self, offset: OffsetId, records: u64, handed_off: Instant) {
        let mut state = self.state.lock().unwrap();
        if state.acked_through.is_some_and(|acked| offset <= acked) {
            self.metrics.add_acked(records, handed_off.elapsed());
        } else {
            state.pending.insert(
                offset,
                Pending {
                    records,
                    handed_off,
                },
            );
        }
    }

    /// Counts everything still unacknowledged as failed. Returns the record count.
    pub fn fail_pending(&self) -> u64 {
        let pending = std::mem::take(&mut self.state.lock().unwrap().pending);
        let records = pending.values().map(|p| p.records).sum();
        self.metrics.add_failed(records);
        records
    }
}

impl AckCallback for AckTracker {
    fn on_ack(&self, offset: OffsetId) {
        let mut state = self.state.lock().unwrap();
        state.acked_through = state.acked_through.max(Some(offset));
        while let Some(entry) = state.pending.first_entry() {
            if *entry.key() > offset {
                break;
            }
            let batch = entry.remove();
            self.metrics
                .add_acked(batch.records, batch.handed_off.elapsed());
        }
    }

    fn on_error(&self, offset: OffsetId, error_message: &str) {
        tracing::warn!(offset, "batch failed: {error_message}");
        if let Some(batch) = self.state.lock().unwrap().pending.remove(&offset) {
            self.metrics.add_failed(batch.records);
        }
    }
}

pub struct OpenStream {
    pub stream: ZerobusStream,
    pub tracker: Arc<AckTracker>,
}

pub struct StreamOpener {
    pub sdk: ZerobusSdk,
    pub credentials: Credentials,
    pub table: String,
    pub max_inflight_batches: usize,
    pub metrics: Arc<Metrics>,
}

impl StreamOpener {
    pub async fn open(&self) -> Result<OpenStream, ZerobusError> {
        let tracker = Arc::new(AckTracker::new(self.metrics.clone()));
        let stream = self
            .sdk
            .stream_builder()
            .table(self.table.as_str())
            .oauth(
                self.credentials.client_id.as_str(),
                self.credentials.client_secret.as_str(),
            )
            .json()
            .max_inflight_requests(self.max_inflight_batches)
            .ack_callback(tracker.clone())
            .build()
            .await?;
        Ok(OpenStream { stream, tracker })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_ack_covers_earlier_and_late_registered_batches() {
        let tracker = AckTracker::new(Arc::new(Metrics::new()));
        let now = Instant::now();
        tracker.register(0, 10, now);
        tracker.register(1, 10, now);
        tracker.register(3, 10, now);
        tracker.on_ack(2);
        tracker.register(2, 10, now); // acknowledged before it was registered
        assert_eq!(tracker.fail_pending(), 10); // only offset 3 is left
        assert_eq!(tracker.fail_pending(), 0);
    }

    #[test]
    fn an_error_removes_the_batch_once() {
        let tracker = AckTracker::new(Arc::new(Metrics::new()));
        tracker.register(0, 5, Instant::now());
        tracker.on_error(0, "test");
        assert_eq!(tracker.fail_pending(), 0);
    }
}
