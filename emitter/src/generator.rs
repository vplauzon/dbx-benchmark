use std::fmt::Write;
use std::sync::Arc;

use anyhow::{Context, Result};
use databricks_zerobus_ingest_sdk::EncodedRecord;
use prost::Message;
use prost_types::{DescriptorProto, FileDescriptorSet};

use crate::config::{Content, Format};
use crate::logs::{unescape, Corpus};

mod protobuf {
    include!(concat!(env!("OUT_DIR"), "/benchmark.rs"));
}

pub fn protobuf_descriptor() -> Result<DescriptorProto> {
    FileDescriptorSet::decode(
        include_bytes!(concat!(env!("OUT_DIR"), "/event_descriptor.bin")).as_slice(),
    )?
    .file
    .into_iter()
    .flat_map(|file| file.message_type)
    .find(|message| message.name() == "Event")
    .context("compiled protobuf descriptor has no Event message")
}

/// Large enough that slices rarely repeat within a compressor's window, which would
/// otherwise make the stored data look unrealistically small.
const POOL_BYTES: usize = 16 * 1024 * 1024;
const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// SplitMix64: small, fast and good enough for filler data.
pub(crate) struct SplitMix64(pub(crate) u64);

impl SplitMix64 {
    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

/// Source of the payload column's text, shared by all streams.
#[derive(Clone)]
pub enum Payloads {
    /// Slices of random URL-safe characters.
    Random(Arc<str>),
    /// Application log lines, see `logs`.
    Logs(Arc<Corpus>),
}

impl Payloads {
    pub fn new(content: Content, seed: u64) -> Self {
        match content {
            Content::Random => Payloads::Random(payload_pool(seed)),
            Content::Logs => Payloads::Logs(Arc::new(Corpus::new(seed))),
        }
    }
}

/// Random ASCII text shared by all streams.
fn payload_pool(seed: u64) -> Arc<str> {
    let mut rng = SplitMix64(seed);
    let mut pool = String::with_capacity(POOL_BYTES);
    while pool.len() < POOL_BYTES {
        let mut bits = rng.next();
        for _ in 0..8 {
            pool.push(ALPHABET[(bits & 63) as usize] as char);
            bits >>= 6;
        }
    }
    pool.into()
}

pub struct RecordGenerator {
    device_prefix: String,
    run_id: String,
    record_size: usize,
    devices: u64,
    payloads: Payloads,
    rng: SplitMix64,
}

impl RecordGenerator {
    pub fn new(
        node: &str,
        stream: u32,
        run_id: &str,
        record_size: usize,
        devices: u64,
        payloads: Payloads,
        seed: u64,
    ) -> Self {
        Self {
            device_prefix: format!("{node}-s{stream}"),
            run_id: run_id.to_owned(),
            record_size,
            devices,
            payloads,
            rng: SplitMix64(seed),
        }
    }

    /// One JSON record of exactly `record_size` bytes. TIMESTAMP is epoch microseconds.
    fn record(&mut self, sequence: u64, event_time_us: i64) -> String {
        let mut json = String::with_capacity(self.record_size);
        self.write_json_header(&mut json, sequence, event_time_us);
        let len = self.record_size.saturating_sub(json.len() + 2);
        self.write_payload(&mut json, len);
        json.push_str("\"}");
        json
    }

    fn write_json_header(&self, json: &mut String, sequence: u64, event_time_us: i64) {
        write!(
            json,
            r#"{{"event_time":{event_time_us},"device_id":"{}-{}","event_type":"{}","payload":""#,
            self.device_prefix,
            sequence % self.devices,
            self.run_id
        )
        .expect("writing to a String cannot fail");
    }

    /// Appends exactly `len` bytes of JSON-escaped payload text.
    fn write_payload(&mut self, out: &mut String, len: usize) {
        match &self.payloads {
            Payloads::Random(pool) => {
                let start = (self.rng.next() % (pool.len() - len + 1) as u64) as usize;
                out.push_str(&pool[start..start + len]);
            }
            Payloads::Logs(corpus) => corpus.write(&mut self.rng, out, len),
        }
    }

    pub fn encode(
        &mut self,
        format: Format,
        sequence: u64,
        event_time_us: i64,
    ) -> (EncodedRecord, usize) {
        match format {
            Format::Json => {
                let json = self.record(sequence, event_time_us);
                let bytes = json.len();
                (EncodedRecord::Json(json), bytes)
            }
            Format::Protobuf => {
                let mut header = String::new();
                self.write_json_header(&mut header, sequence, event_time_us);
                let mut payload = String::with_capacity(self.record_size);
                self.write_payload(
                    &mut payload,
                    self.record_size.saturating_sub(header.len() + 2),
                );
                let event = protobuf::Event {
                    event_time: event_time_us,
                    device_id: format!("{}-{}", self.device_prefix, sequence % self.devices),
                    event_type: Some(self.run_id.clone()),
                    // Same text as JSON; record_size counted its escapes.
                    payload: Some(unescape(payload)),
                };
                let proto = event.encode_to_vec();
                let bytes = proto.len();
                (EncodedRecord::Proto(proto), bytes)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost_types::field_descriptor_proto::{Label, Type};

    #[test]
    fn compiled_descriptor_matches_the_reset_table_columns() {
        let ddl = include_str!("../../scripts/reset-table.sh");
        let (_, columns) = ddl.split_once("CREATE TABLE $ZEROBUS_TABLE (").unwrap();
        let (columns, _) = columns.split_once(')').unwrap();
        let descriptor = protobuf_descriptor().unwrap();
        assert_eq!(descriptor.field.len(), columns.trim().lines().count());
        for (index, (column, field)) in columns.trim().lines().zip(&descriptor.field).enumerate() {
            let mut parts = column.trim().trim_end_matches(',').split_whitespace();
            assert_eq!(parts.next(), Some(field.name()));
            let expected_type = match parts.next().unwrap() {
                "TIMESTAMP" => Type::Int64,
                "STRING" => Type::String,
                ty => panic!("unexpected table column type: {ty}"),
            };
            assert_eq!(field.r#type(), expected_type);
            assert_eq!(field.number(), index as i32 + 1);
            let label = if parts.collect::<Vec<_>>() == ["NOT", "NULL"] {
                Label::Required
            } else {
                Label::Optional
            };
            assert_eq!(field.label(), label);
        }
    }

    #[test]
    fn compiled_protobuf_preserves_the_json_values_and_reports_its_own_size() {
        for content in [Content::Random, Content::Logs] {
            let payloads = Payloads::new(content, 42);
            let generator =
                || RecordGenerator::new("vm", 3, "run", 1000, 1000, payloads.clone(), 42);
            let mut json = generator();
            let mut proto = generator();
            let timestamps = [0, 1_798_550_687_000_000, -1];
            // Enough log records to include quotes, backslashes and stack traces.
            for sequence in 0..20_000 {
                let timestamp = timestamps[sequence as usize % timestamps.len()];
                let (EncodedRecord::Json(value), 1000) =
                    json.encode(Format::Json, sequence, timestamp)
                else {
                    panic!("expected 1000 JSON bytes");
                };
                let (EncodedRecord::Proto(bytes), size) =
                    proto.encode(Format::Protobuf, sequence, timestamp)
                else {
                    panic!("expected protobuf bytes");
                };
                assert_eq!(size, bytes.len());
                assert!(size < value.len());
                let json: serde_json::Value = serde_json::from_str(&value).unwrap();
                let event = protobuf::Event::decode(bytes.as_slice()).unwrap();
                assert_eq!(event.event_time, json["event_time"].as_i64().unwrap());
                assert_eq!(Some(event.device_id.as_str()), json["device_id"].as_str());
                assert_eq!(event.event_type.as_deref(), json["event_type"].as_str());
                assert_eq!(event.payload.as_deref(), json["payload"].as_str());
            }
        }
    }

    #[test]
    fn records_are_valid_json_of_the_exact_size() {
        // Longest names the configuration accepts, at the smallest accepted size.
        let name = "x".repeat(64);
        for content in [Content::Random, Content::Logs] {
            let payloads = Payloads::new(content, 1);
            for size in [300, 301, 1_000, 100_000] {
                let mut generator =
                    RecordGenerator::new(&name, 999, &name, size, 1_000, payloads.clone(), 7);
                for sequence in (0..5_000).chain([999_999, 1_000_000]) {
                    let record = generator.record(sequence, 1_798_550_687_000_000);
                    assert_eq!(record.len(), size);
                    let value: serde_json::Value = serde_json::from_str(&record).unwrap();
                    assert_eq!(value["event_time"], 1_798_550_687_000_000_i64);
                    assert_eq!(value["event_type"], name.as_str());
                }
            }
        }
    }

    /// Records per second for each content source. Run with:
    /// cargo test --release generation_throughput -- --ignored --nocapture
    #[test]
    #[ignore = "benchmark"]
    fn generation_throughput() {
        for format in [Format::Json, Format::Protobuf] {
            for content in [Content::Random, Content::Logs] {
                let started = std::time::Instant::now();
                let payloads = Payloads::new(content, 1);
                let setup = started.elapsed();
                for size in [1_000, 10_000] {
                    let mut generator =
                        RecordGenerator::new("vm", 0, "bench", size, 1_000, payloads.clone(), 1);
                    let count = 4_000_000_000 / size as u64;
                    let started = std::time::Instant::now();
                    let mut bytes = 0;
                    for sequence in 0..count {
                        bytes += generator.encode(format, sequence, 0).1;
                    }
                    let seconds = started.elapsed().as_secs_f64();
                    println!(
                        "{format:?} {content:?} {size} B: {:.0} records/s, {:.0} MB/s encoded, setup {setup:?}",
                        count as f64 / seconds,
                        bytes as f64 / seconds / 1e6
                    );
                }
            }
        }
    }
}
