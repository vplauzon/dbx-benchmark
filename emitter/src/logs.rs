//! Readable application log text for `--content logs`.
//!
//! Everything except the correlation GUID is rendered once at startup, already escaped for JSON,
//! so a record only costs a few copies. All text is ASCII, so byte offsets are char boundaries.

use std::fmt::Write;

use crate::config::MAX_BATCH_BYTES;
use crate::generator::SplitMix64;

/// Out of 10,000 records.
const ERROR_PER_10K: u64 = 5;
const INFORMATION_PER_10K: u64 = 400;

const WARNING_BODIES: usize = 8_192;
const INFORMATION_BODIES: usize = 2_048;
const ERROR_BODIES: usize = 512;
/// Like the random pool, large enough that context rarely repeats within a compressor's window.
const CONTEXT_BYTES: usize = 16 * 1024 * 1024;
const GUID_LEN: usize = 36;

const AREAS: [&str; 13] = [
    "Ingest",
    "Storage",
    "Auth",
    "Billing",
    "Catalog",
    "Search",
    "Gateway",
    "Scheduler",
    "Telemetry",
    "Notify",
    "Export",
    "Checkout",
    "Inventory",
];
const ROLES: [&str; 10] = [
    "Controller",
    "Worker",
    "Client",
    "Cache",
    "Router",
    "Writer",
    "Reader",
    "Validator",
    "Monitor",
    "Dispatcher",
];
const HOSTS: [&str; 6] = [
    "api.example.com",
    "files.example.net",
    "auth.example.org",
    "cdn.example.com",
    "queue.example.net",
    "config.example.org",
];
const PATHS: [&str; 8] = [
    "orders",
    "invoices",
    "devices",
    "reports",
    "users",
    "shipments",
    "catalog",
    "sessions",
];
const METHODS: [&str; 4] = ["GET", "POST", "PUT", "DELETE"];
const FILES: [&str; 6] = [
    "daily-report.csv",
    "inventory.parquet",
    "price list.xlsx",
    "backup-part.tar.gz",
    "thumbnails.zip",
    "settings.json",
];
const QUEUES: [&str; 5] = ["orders-in", "email-out", "audit", "resize-jobs", "sync"];
const CODECS: [&str; 4] = ["gzip", "zstd", "lz4", "brotli"];
const SECTIONS: [&str; 5] = ["Limits", "Features", "Endpoints", "Retention", "Routing"];
const OPERATIONS: [&str; 6] = [
    "SaveOrder",
    "PublishEvent",
    "RefreshIndex",
    "UploadChunk",
    "SendReceipt",
    "SyncProfile",
];
const FRAME_METHODS: [&str; 8] = [
    "ProcessAsync",
    "HandleBatch",
    "SendAsync",
    "ReadChunk",
    "Validate",
    "Dispatch",
    "FlushAsync",
    "Execute",
];
const EXCEPTIONS: [(&str, &str); 6] = [
    (
        "Bench.Net.UpstreamTimeoutException",
        "upstream did not answer in time",
    ),
    (
        "Bench.Storage.ChecksumMismatchException",
        "block checksum does not match its manifest",
    ),
    (
        "Bench.Auth.TokenRejectedException",
        "the identity provider rejected the token",
    ),
    (
        "Bench.Queue.PoisonMessageException",
        "message exceeded its delivery count",
    ),
    (
        "Bench.Compression.CorruptBlockException",
        "compressed block ends early",
    ),
    (
        "Bench.Data.DuplicateKeyException",
        "a row with the same key already exists",
    ),
];
const CONTEXT_KEYS: [&str; 14] = [
    "host",
    "region",
    "latency_ms",
    "retry",
    "bytes",
    "thread",
    "status",
    "route",
    "shard",
    "elapsed_ms",
    "build",
    "outcome",
    "component",
    "session",
];
const REGIONS: [&str; 5] = [
    "eastus2",
    "westeurope",
    "centralus",
    "southeastasia",
    "canadacentral",
];
const OUTCOMES: [&str; 4] = ["ok", "retried", "skipped", "deferred"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    Warning,
    Information,
    Error,
}

impl Level {
    fn as_str(self) -> &'static str {
        match self {
            Level::Warning => "Warning",
            Level::Information => "Information",
            Level::Error => "Error",
        }
    }
}

pub struct Corpus {
    warning: Vec<String>,
    information: Vec<String>,
    error: Vec<String>,
    /// Space-separated key=value pairs; never needs escaping.
    context: String,
    /// Offsets where a pair starts.
    context_starts: Vec<u32>,
}

impl Corpus {
    pub fn new(seed: u64) -> Self {
        let mut rng = SplitMix64(seed);
        let mut bodies =
            |count, level| (0..count).map(|_| escape(&body(&mut rng, level))).collect();
        let warning = bodies(WARNING_BODIES, Level::Warning);
        let information = bodies(INFORMATION_BODIES, Level::Information);
        let error = bodies(ERROR_BODIES, Level::Error);
        let (context, context_starts) = context(&mut rng);
        Self {
            warning,
            information,
            error,
            context,
            context_starts,
        }
    }

    /// Appends exactly `len` bytes of JSON-escaped log text to `out`.
    pub fn write(&self, rng: &mut SplitMix64, out: &mut String, len: usize) {
        let end = out.len() + len;
        let pick = rng.next();
        let level = level(pick);
        let bodies = match level {
            Level::Warning => &self.warning,
            Level::Information => &self.information,
            Level::Error => &self.error,
        };
        out.push_str(level.as_str());
        out.push_str(" [");
        write_guid(out, rng.next(), rng.next());
        out.push_str("] ");
        out.push_str(&bodies[((pick >> 16) % bodies.len() as u64) as usize]);
        if out.len() >= end {
            out.truncate(end);
            // Never leave half of an escape sequence such as \n or \".
            if out.bytes().rev().take_while(|&b| b == b'\\').count() % 2 == 1 {
                out.pop();
                out.push(' ');
            }
            return;
        }
        out.push(' ');
        let filler = end - out.len();
        let starts = &self.context_starts;
        let start = starts[(rng.next() % starts.len() as u64) as usize] as usize;
        out.push_str(&self.context[start..start + filler]);
    }
}

fn level(pick: u64) -> Level {
    match pick % 10_000 {
        n if n < ERROR_PER_10K => Level::Error,
        n if n < ERROR_PER_10K + INFORMATION_PER_10K => Level::Information,
        _ => Level::Warning,
    }
}

fn escape(text: &str) -> String {
    let quoted = serde_json::to_string(text).expect("a string always serializes");
    quoted[1..quoted.len() - 1].to_owned()
}

/// Reverses `escape` for the protobuf payload.
pub fn unescape(json: String) -> String {
    if !json.contains('\\') {
        return json;
    }
    let mut text = String::with_capacity(json.len());
    let mut rest = json.as_str();
    while let Some(index) = rest.find('\\') {
        text.push_str(&rest[..index]);
        let escaped = rest.as_bytes()[index + 1];
        text.push(match escaped {
            b'n' => '\n',
            b't' => '\t',
            b'r' => '\r',
            b'"' | b'\\' | b'/' => escaped as char,
            other => unreachable!("log text has no escape \\{}", other as char),
        });
        rest = &rest[index + 2..];
    }
    text.push_str(rest);
    text
}

fn write_guid(out: &mut String, high: u64, low: u64) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    // Version 4, RFC 4122 variant.
    let high = (high & !0xF000) | 0x4000;
    let low = (low & !(0xC << 60)) | (0x8 << 60);
    let mut guid = [b'-'; GUID_LEN];
    let digits = [0..8, 9..13, 14..18, 19..23, 24..36].into_iter().flatten();
    for (index, position) in digits.enumerate() {
        let word = if index < 16 { high } else { low };
        guid[position] = HEX[((word >> (60 - 4 * (index % 16))) & 0xF) as usize];
    }
    out.push_str(std::str::from_utf8(&guid).expect("hex is ASCII"));
}

fn pick<'a>(rng: &mut SplitMix64, values: &[&'a str]) -> &'a str {
    values[(rng.next() % values.len() as u64) as usize]
}

fn range(rng: &mut SplitMix64, low: u64, high: u64) -> u64 {
    low + rng.next() % (high - low + 1)
}

fn component(rng: &mut SplitMix64) -> String {
    format!("{}.{}", pick(rng, &AREAS), pick(rng, &ROLES))
}

fn url(rng: &mut SplitMix64) -> String {
    format!(
        "https://{}/api/v{}/{}/{}",
        pick(rng, &HOSTS),
        range(rng, 1, 3),
        pick(rng, &PATHS),
        range(rng, 1, 999_999)
    )
}

/// One message without the level and GUID, before escaping.
fn body(rng: &mut SplitMix64, level: Level) -> String {
    let component = component(rng);
    let mut text = format!("{component}: ");
    if level == Level::Error {
        error_message(rng, &mut text);
    } else {
        message(rng, &mut text);
    }
    text
}

fn message(rng: &mut SplitMix64, text: &mut String) {
    let r = &mut *rng;
    let _ = match r.next() % 12 {
        0 => write!(
            text,
            "HTTP {} {} returned {} in {} ms (attempt {} of {})",
            pick(r, &METHODS),
            url(r),
            pick(r, &["200", "202", "304", "404", "409", "429", "503"]),
            range(r, 2, 9_000),
            range(r, 1, 3),
            3
        ),
        1 => write!(
            text,
            "Token refresh for client \"{}\" took {} ms; cached token expires in {} s",
            component(r),
            range(r, 5, 2_500),
            range(r, 30, 3_600)
        ),
        2 => {
            let raw = range(r, 1_000, 50_000_000);
            let ratio = range(r, 8, 95);
            write!(
                text,
                "Compressed {} bytes to {} bytes with {} level {} ({}% of input)",
                raw,
                raw * ratio / 100,
                pick(r, &CODECS),
                range(r, 1, 9),
                ratio
            )
        }
        3 => write!(
            text,
            "Queue \"{}\" depth is {} messages, oldest message age {} s, {} consumers",
            pick(r, &QUEUES),
            range(r, 0, 250_000),
            range(r, 0, 7_200),
            range(r, 1, 64)
        ),
        4 => {
            let kb = range(r, 1, 900_000);
            let ms = range(r, 10, 120_000);
            write!(
                text,
                "Downloaded \"{}\" from {} to D:\\cache\\{} ({} KB in {} ms, {} KB/s)",
                pick(r, &FILES),
                url(r),
                range(r, 1, 512),
                kb,
                ms,
                kb * 1_000 / ms
            )
        }
        5 => write!(
            text,
            "Cache {} hit ratio {}% over the last {} lookups, evicted {} entries",
            component(r),
            range(r, 10, 99),
            range(r, 100, 1_000_000),
            range(r, 0, 50_000)
        ),
        6 => write!(
            text,
            "Retrying {} after {} ms backoff, attempt {} of {}",
            pick(r, &OPERATIONS),
            range(r, 50, 30_000),
            range(r, 1, 7),
            8
        ),
        7 => write!(
            text,
            "Connection pool for {} has {} busy and {} idle connections, wait time {} ms",
            pick(r, &HOSTS),
            range(r, 0, 512),
            range(r, 0, 64),
            range(r, 0, 5_000)
        ),
        8 => write!(
            text,
            "Disk volume /mnt/data{} at {}% capacity, {} GB free, threshold {}%",
            range(r, 0, 7),
            range(r, 40, 99),
            range(r, 1, 4_000),
            pick(r, &["80", "85", "90", "95"])
        ),
        9 => write!(
            text,
            "Configuration section \"{}\" reloaded from {}, {} keys changed",
            pick(r, &SECTIONS),
            url(r),
            range(r, 0, 40)
        ),
        10 => write!(
            text,
            "Job {}-{} finished in {} s, processed {} items, skipped {}",
            pick(r, &OPERATIONS),
            range(r, 1, 99_999),
            range(r, 1, 7_200),
            range(r, 0, 5_000_000),
            range(r, 0, 10_000)
        ),
        _ => write!(
            text,
            "Throttled {} requests to {} for {} ms, limit {} per second",
            range(r, 1, 20_000),
            url(r),
            range(r, 100, 60_000),
            pick(r, &["100", "500", "1000", "5000"])
        ),
    };
}

fn error_message(rng: &mut SplitMix64, text: &mut String) {
    let r = &mut *rng;
    let (exception, detail) = EXCEPTIONS[(r.next() % EXCEPTIONS.len() as u64) as usize];
    let _ = write!(
        text,
        "Request {} {} aborted after {} ms\n{}: {} (operation {}, attempt {})",
        pick(r, &METHODS),
        url(r),
        range(r, 1, 120_000),
        exception,
        detail,
        pick(r, &OPERATIONS),
        range(r, 1, 8)
    );
    for _ in 0..range(r, 4, 9) {
        let area = pick(r, &AREAS);
        let role = pick(r, &ROLES);
        let _ = write!(
            text,
            "\n   at Bench.{area}.{role}.{}(Request request) in /src/{area}/{role}.cs:line {}",
            pick(r, &FRAME_METHODS),
            range(r, 12, 1_400)
        );
    }
}

fn context(rng: &mut SplitMix64) -> (String, Vec<u32>) {
    // Any start leaves room for the longest filler, which is shorter than MAX_BATCH_BYTES.
    let mut text = String::with_capacity(CONTEXT_BYTES + MAX_BATCH_BYTES + 64);
    let mut starts = Vec::new();
    while text.len() < CONTEXT_BYTES + MAX_BATCH_BYTES {
        if text.len() < CONTEXT_BYTES {
            starts.push(text.len() as u32);
        }
        let r = &mut *rng;
        let key = pick(r, &CONTEXT_KEYS);
        let _ = match key {
            "host" => write!(text, "host=node-{:03}", range(r, 1, 400)),
            "region" => write!(text, "region={}", pick(r, &REGIONS)),
            "status" => write!(
                text,
                "status={}",
                pick(r, &["200", "201", "204", "304", "429"])
            ),
            "route" => write!(text, "route=/api/v{}/{}", range(r, 1, 3), pick(r, &PATHS)),
            "build" => write!(text, "build=2026.{}.{}", range(r, 1, 12), range(r, 1, 400)),
            "outcome" => write!(text, "outcome={}", pick(r, &OUTCOMES)),
            "component" => write!(text, "component={}", component(r)),
            _ => write!(text, "{key}={}", range(r, 0, 99_999)),
        };
        text.push(' ');
    }
    (text, starts)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(corpus: &Corpus, rng: &mut SplitMix64, len: usize) -> String {
        let mut out = String::new();
        corpus.write(rng, &mut out, len);
        out
    }

    #[test]
    fn levels_follow_the_configured_ratios() {
        let corpus = Corpus::new(3);
        let mut rng = SplitMix64(11);
        let mut counts = [0u32; 3];
        let total = 1_000_000;
        for _ in 0..total {
            let text = sample(&corpus, &mut rng, 80);
            let index = ["Warning ", "Information ", "Error "]
                .iter()
                .position(|level| text.starts_with(level))
                .unwrap_or_else(|| panic!("no level word: {text}"));
            counts[index] += 1;
        }
        let share = |count: u32| f64::from(count) / f64::from(total);
        assert!((share(counts[0]) - 0.9595).abs() < 0.002, "{counts:?}");
        assert!((share(counts[1]) - 0.04).abs() < 0.002, "{counts:?}");
        assert!((share(counts[2]) - 0.0005).abs() < 0.0002, "{counts:?}");
    }

    #[test]
    fn text_is_readable_and_only_error_rows_mention_error() {
        let corpus = Corpus::new(5);
        let mut rng = SplitMix64(9);
        let mut errors = 0;
        for index in 0..300_000 {
            let len = [80, 300, 4_000][index % 3];
            let text = unescape(sample(&corpus, &mut rng, len));
            assert!(text
                .bytes()
                .all(|b| b == b'\n' || (b' '..=b'~').contains(&b)));
            let guid = &text[text.find('[').unwrap() + 1..][..GUID_LEN];
            assert!(
                guid.bytes().all(|b| b == b'-' || b.is_ascii_hexdigit()),
                "{guid}"
            );
            if text.starts_with("Error ") {
                errors += 1;
                if len >= 4_000 {
                    assert!(text.contains("Exception: "), "{text}");
                    assert!(text.matches("\n   at Bench.").count() >= 4, "{text}");
                }
            } else {
                assert!(!text.to_ascii_lowercase().contains("error"), "{text}");
                assert!(!text.contains('\n'), "{text}");
            }
        }
        assert!(errors > 0);
    }

    #[test]
    fn truncation_never_splits_an_escape_sequence() {
        let corpus = Corpus::new(1);
        // Seeds whose first draw selects Error, whose text has the most escapes.
        let seeds = (0..)
            .filter(|&seed| level(SplitMix64(seed).next()) == Level::Error)
            .take(50);
        for seed in seeds {
            for len in 1..1_500 {
                let text = sample(&corpus, &mut SplitMix64(seed), len);
                assert!(text.starts_with(&"Error "[..len.min(6)]));
                assert_eq!(text.len(), len);
                serde_json::from_str::<String>(&format!("\"{text}\"")).unwrap();
            }
        }
    }
}
