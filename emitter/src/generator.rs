use std::fmt::Write;
use std::sync::Arc;

/// Large enough that slices rarely repeat within a compressor's window, which would
/// otherwise make the stored data look unrealistically small.
const POOL_BYTES: usize = 16 * 1024 * 1024;
const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// SplitMix64: small, fast and good enough for filler data.
struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

/// Random ASCII text shared by all streams.
pub fn payload_pool(seed: u64) -> Arc<str> {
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
    pool: Arc<str>,
    rng: SplitMix64,
}

impl RecordGenerator {
    pub fn new(
        node: &str,
        stream: u32,
        run_id: &str,
        record_size: usize,
        devices: u64,
        pool: Arc<str>,
        seed: u64,
    ) -> Self {
        Self {
            device_prefix: format!("{node}-s{stream}"),
            run_id: run_id.to_owned(),
            record_size,
            devices,
            pool,
            rng: SplitMix64(seed),
        }
    }

    /// One JSON record of exactly `record_size` bytes. TIMESTAMP is epoch microseconds.
    pub fn record(&mut self, sequence: u64, event_time_us: i64) -> String {
        let mut json = String::with_capacity(self.record_size);
        write!(
            json,
            r#"{{"event_time":{event_time_us},"device_id":"{}-{}","event_type":"{}","payload":""#,
            self.device_prefix,
            sequence % self.devices,
            self.run_id
        )
        .expect("writing to a String cannot fail");
        let filler = self.record_size.saturating_sub(json.len() + 2);
        let start = (self.rng.next() % (self.pool.len() - filler + 1) as u64) as usize;
        json.push_str(&self.pool[start..start + filler]);
        json.push_str("\"}");
        json
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_are_valid_json_of_the_exact_size() {
        let pool = payload_pool(1);
        // Longest names the configuration accepts, at the smallest accepted size.
        let name = "x".repeat(64);
        for size in [300, 1_000, 100_000] {
            let mut generator =
                RecordGenerator::new(&name, 999, &name, size, 1_000, pool.clone(), 7);
            for sequence in [0, 1, 999, 1_000_000] {
                let record = generator.record(sequence, 1_798_550_687_000_000);
                assert_eq!(record.len(), size);
                let value: serde_json::Value = serde_json::from_str(&record).unwrap();
                assert_eq!(value["event_time"], 1_798_550_687_000_000_i64);
                assert_eq!(value["event_type"], name.as_str());
            }
        }
    }
}
