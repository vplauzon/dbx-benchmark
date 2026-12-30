use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use databricks_zerobus_ingest_sdk::{
    AckCallback, EncodedRecord, OffsetId, ZerobusError, ZerobusSdk, ZerobusStream,
};
use prost_types::DescriptorProto;
use tokio::time::Instant;

use crate::metrics::Metrics;
use crate::secrets::Credentials;

struct Pending {
    records: u64,
    encoded_bytes: u64,
    handed_off: Instant,
}

#[derive(Default)]
struct AckState {
    acked_through: Option<OffsetId>,
    pending: BTreeMap<OffsetId, Pending>,
    opened_at: Option<Instant>,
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

    pub fn register(
        &self,
        offset: OffsetId,
        records: u64,
        encoded_bytes: u64,
        handed_off: Instant,
    ) {
        let mut state = self.state.lock().unwrap();
        if state.acked_through.is_some_and(|acked| offset <= acked) {
            self.metrics
                .add_acked(records, encoded_bytes, handed_off.elapsed());
        } else {
            state.pending.insert(
                offset,
                Pending {
                    records,
                    encoded_bytes,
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
        if let Some(opened_at) = state.opened_at.take() {
            self.metrics.first_ack(opened_at.elapsed());
        }
        state.acked_through = state.acked_through.max(Some(offset));
        while let Some(entry) = state.pending.first_entry() {
            if *entry.key() > offset {
                break;
            }
            let batch = entry.remove();
            self.metrics.add_acked(
                batch.records,
                batch.encoded_bytes,
                batch.handed_off.elapsed(),
            );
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
    stream: ZerobusStream,
    tracker: Arc<AckTracker>,
    stats_id: u64,
}

impl OpenStream {
    pub async fn send(
        &self,
        batch: Vec<EncodedRecord>,
        encoded_bytes: u64,
    ) -> Result<Option<OffsetId>, ZerobusError> {
        let count = batch.len() as u64;
        // Backpressure in the SDK is part of the measured ack latency.
        let handed_off = Instant::now();
        let result = self.stream.ingest_records_offset(batch).await;
        if !matches!(result, Ok(None)) {
            self.tracker.metrics.add_sent(count);
        }
        match result {
            Ok(Some(offset)) => self
                .tracker
                .register(offset, count, encoded_bytes, handed_off),
            Err(_) => self.tracker.metrics.add_failed(count),
            Ok(None) => {}
        }
        result
    }

    /// Sends a replacement probe without counting it. The caller either counts it with
    /// `track` or, if the SDK reports a failure, resends the same records on the old stream.
    pub async fn send_untracked(
        &self,
        batch: Vec<EncodedRecord>,
    ) -> Result<Option<OffsetId>, ZerobusError> {
        self.stream.ingest_records_offset(batch).await
    }

    pub fn track(&self, offset: OffsetId, records: u64, encoded_bytes: u64, handed_off: Instant) {
        self.tracker.metrics.add_sent(records);
        self.tracker
            .register(offset, records, encoded_bytes, handed_off);
    }

    pub async fn wait_for_ack(&self, offset: OffsetId) -> Result<(), ZerobusError> {
        self.stream.wait_for_offset(offset).await
    }

    pub fn fail_pending(&self) {
        self.tracker.fail_pending();
    }

    pub async fn drain(self, slot: u32) {
        // Keep SDK recovery available while the retired stream waits for its last ack.
        if let Err(error) = self.stream.flush().await {
            tracing::warn!(slot, "drain failed: {error}");
        }
        self.close(slot).await;
    }

    pub async fn close(mut self, slot: u32) {
        // SDK close flushes pending acknowledgments before shutting down.
        if let Err(error) = self.stream.close().await {
            tracing::warn!(slot, "close failed: {error}");
        }
        let unacked = self.tracker.fail_pending();
        tracing::info!(
            slot,
            unacked,
            sdk_reconnects = self.stream.stats().reconnects,
            "stream closed"
        );
    }
}

impl Drop for OpenStream {
    fn drop(&mut self) {
        self.tracker.metrics.stream_closed(self.stats_id);
    }
}

pub struct StreamOpener {
    pub sdk: ZerobusSdk,
    pub credentials: Credentials,
    pub table: String,
    pub max_inflight_batches: usize,
    pub protobuf: Option<DescriptorProto>,
    pub open_gate: Option<tokio::sync::Mutex<()>>,
    pub metrics: Arc<Metrics>,
}

impl StreamOpener {
    pub async fn open(&self) -> Result<OpenStream, ZerobusError> {
        let open = self.open_before(None).await?;
        Ok(open.expect("opening without a deadline cannot be skipped"))
    }

    pub async fn open_before(
        &self,
        cutoff: Option<Instant>,
    ) -> Result<Option<OpenStream>, ZerobusError> {
        let _opening = match &self.open_gate {
            Some(gate) => Some(gate.lock().await),
            None => None,
        };
        if cutoff.is_some_and(|cutoff| Instant::now() >= cutoff) {
            return Ok(None);
        }
        let tracker = Arc::new(AckTracker::new(self.metrics.clone()));
        let builder = self
            .sdk
            .stream_builder()
            .table(self.table.as_str())
            .oauth(
                self.credentials.client_id.as_str(),
                self.credentials.client_secret.as_str(),
            )
            .max_inflight_requests(self.max_inflight_batches)
            .ack_callback(tracker.clone());
        let stream = match &self.protobuf {
            Some(descriptor) => builder.compiled_proto(descriptor.clone()),
            None => builder.json(),
        }
        .build()
        .await?;
        tracker.state.lock().unwrap().opened_at = Some(Instant::now());
        let stats_id = self.metrics.stream_opened(stream.stats_reader());
        Ok(Some(OpenStream {
            stream,
            tracker,
            stats_id,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_ack_covers_earlier_and_late_registered_batches() {
        let tracker = AckTracker::new(Arc::new(Metrics::new()));
        let now = Instant::now();
        tracker.register(0, 10, 100, now);
        tracker.register(1, 10, 100, now);
        tracker.register(3, 10, 100, now);
        tracker.on_ack(2);
        tracker.register(2, 10, 100, now); // acknowledged before it was registered
        assert_eq!(tracker.fail_pending(), 10); // only offset 3 is left
        assert_eq!(tracker.fail_pending(), 0);
    }

    #[test]
    fn an_error_removes_the_batch_once() {
        let tracker = AckTracker::new(Arc::new(Metrics::new()));
        tracker.register(0, 5, 50, Instant::now());
        tracker.on_error(0, "test");
        assert_eq!(tracker.fail_pending(), 0);
    }
}
