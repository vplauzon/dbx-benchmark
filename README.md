# dbx-benchmark

Measures the performance of the following ingestion path, and finds its breaking points: the load at which throughput stops keeping up, latency climbs or records fail.

    load generator VMs -> Zerobus Ingest -> Unity Catalog managed Delta table -> Lakehouse//RT

## Layout

| Path | Purpose |
|---|---|
| `emitter/` | Rust load generator |
| `scripts/bootstrap.sh` | Downloads and verifies a published build on a node |
| `scripts/run.sh` | Starts a run on every running VM of the scale set |
| `scripts/status.sh` | Shows emitter state and last metrics per VM |
| `scripts/reset-table.sh` | Recreates the table and deletes its old folder, between tests |
| `scripts/table-files.sh` | Active data files and blobs in the table folder, once or periodically |
| `scripts/lib.sh` | Shared helpers (SQL Statement Execution API, Unity Catalog, ADLS paths) |
| `sql/results.sql` | Volume, latency and data files per minute for a run, and log levels for `--content logs` |

## How the load works

- **Open loop.** Record N is due at `start + N / rate`, and that due time is its `event_time`. If the emitter or Zerobus falls behind, latency rises; the delay is not hidden.
- **Record size and offered rate** are measured in JSON-equivalent bytes in both formats. Protobuf encodes the same field values with the compiled schema in [`emitter/proto/event.proto`](emitter/proto/event.proto), which matches the table created by the reset script. 1 MB = 1,000,000 bytes.
- **Payload text** (`--content`). `random` fills the `payload` column with random URL-safe characters. `logs` fills it with readable application log text, so term search and compression behave as they would on log data. The table schema is the same for both.
- **Batches.** Every 100 ms each stream hands off what is due, in batches of up to 1 MB.
- **Failures** are counted and not replayed. The SDK's own reconnects do resend unacknowledged batches, so the table can hold duplicates.
- **Run ID** is stored in `event_type`, so a query can isolate a run without a schema change.

## Metrics

One JSON line on stdout every 10 seconds, then a `summary` line. Key fields:

| Field | Meaning |
|---|---|
| `acked_bytes` / `acked_mb_per_min` | Durable bytes and throughput in JSON-equivalent units |
| `acked_encoded_bytes` / `format` | Durable encoded record bytes, excluding transport overhead and retransmissions, and the encoding used |
| `content` | Payload text, `random` or `logs` |
| `lag_records` | Due but not yet handed to the SDK. Steady growth means the target is not met |
| `ack_ms_p50` / `p95` / `p99` | Hand-off to durability ack. This is **not** end-to-end latency; use `sql/results.sql` for that |
| `failed_records` | Never acknowledged |
| `streams` / `open_streams` | Logical slots and current open SDK stream handles, including replacements and drains |
| `streams_recycled` / `recycle_failures` | Successful handovers and failed replacement opens or probes |
| `sdk_reconnects` / `streams_reopened` | Successful SDK recoveries and stream reopens initiated by the emitter after send errors |
| `open_to_first_ack_ms_p50` / `_p95` / `_p99` | Time from completing stream open to its first ack, including any wait for due traffic; `null` when `open_to_first_ack_samples` is zero |

## Table fragmentation

Small commits from many streams create many small files. Two views of it:

- `sql/results.sql` query 3: commits, files added and removed, and active data files per minute, rebuilt from `DESCRIBE HISTORY`. Query 4 (`DESCRIBE DETAIL`) gives the current `numFiles` to check it against.
- `scripts/table-files.sh [interval]`: one JSON line per sample with `active_files` (from `DESCRIBE DETAIL`) and `blobs`, the physical count in the table folder. `blobs` also includes `_delta_log` and data files removed but not yet vacuumed.

## Between tests

`scripts/reset-table.sh` drops and recreates the table (same schema, clustering, properties and grant), then deletes the old table folder in storage. Every test therefore starts at version 0 with an empty folder. Unity Catalog would otherwise keep a dropped managed table's files for days.

## Build

Build from source with Rust:

    cargo test
    cargo build --release

Commit `Cargo.lock`: CI and releases build with `--locked`.

Prebuilt Linux x86_64 binaries (Ubuntu 24.04, glibc), no build needed:

- **Latest `main`**: every push to `main` (or Actions → **Publish latest binaries** → **Run workflow**) replaces the `latest` prerelease (`.github/workflows/latest.yml`):
  `https://github.com/vplauzon/dbx-benchmark/releases/download/latest/dbx-emitter-linux-x86_64.tar.gz` and `.sha256`
- **Fixed version**: Actions → **Release** → **Run workflow** with a version such as `v0.1.0` (or push a `v*` tag) publishes a release (`.github/workflows/release.yml`).

`EMITTER_RELEASE` in `bench.env` picks which one the nodes install. `bench.env.example` pins `v0.4.0`, so every experiment uses the same binary; `run.sh` prints the release it installs. Use `v0.4.0` or later with the current launcher.

## Emitter options

`dbx-emitter --help` prints the same list. The source of truth is `emitter/src/config.rs`. The only environment variable read is `RUST_LOG` (log level, default `info`).

| Flag | Default | Meaning |
|---|---|---|
| `--endpoint` | required | Zerobus endpoint, `<workspace-id>.zerobus.<region>.azuredatabricks.net` |
| `--workspace-url` | required | `https://adb-<id>.<n>.azuredatabricks.net` |
| `--table` | required | `catalog.schema.table` |
| `--key-vault-url` | required | Key Vault holding `zerobus-client-id` and `zerobus-client-secret` |
| `--managed-identity-client-id` | required | User-assigned identity the VM uses to read Key Vault |
| `--run-id` | required | Written to `event_type` so SQL can isolate a run |
| `--node` | required | Node name in metrics and `device_id` prefix |
| `--target-mb-per-min` | required | Target for this process (1 MB = 1,000,000 bytes) |
| `--record-size` | 1000 | Serialized JSON bytes per record, 300 to 1,000,000 |
| `--streams` | 1 | Logical stream slots in this process |
| `--max-inflight-batches` | 128 | Unacknowledged batches per physical stream before hand-off blocks; up to about this value × 1 MB per open stream |
| `--stream-lifetime` | 0s | Time to cycle through all slots, e.g. `2m`; `0s` disables recycling |
| `--format` | json | `json` or `protobuf`; neither changes the offered rate or record size in JSON-equivalent bytes |
| `--content` | random | Text of the `payload` column: `random` characters or readable `logs` (see below); the record size is the same |
| `--duration` | 5m | Length of the run, e.g. `90s`, `10m`, `1h30m` |
| `--start-at` | now | UTC start time, e.g. `2026-12-29T15:00:00Z` (see below) |

Fixed in code (`emitter/src/config.rs`): batch hand-off every 100 ms, batches up to 1,000,000 bytes, 1,000 distinct `device_id` values per stream, a metrics line every 10 s.

Because credentials come only from Key Vault through a managed identity, the emitter runs on the Azure VMs, not on a workstation.

## Timing a run

`--start-at` (UTC, e.g. `2026-12-29T15:00:00Z`) and `--duration` (e.g. `90s`, `10m`, `1h`) define one window for every node. Each node opens its streams 10 s before the start time. A node that is ready late starts right away and still stops at start + duration, so the nodes overlap for most of the window and all stop at the same time. A node whose window is already over exits with an error. Without `--start-at`, a node starts as soon as its streams are open.

`run.sh` always passes `--start-at`: the next whole minute at least 2 min + 20 s per VM from now, which leaves time to deploy to every VM.

With recycling enabled, the emitter attempts one round-robin replacement every `stream-lifetime / streams`, skipping missed ticks and starting no replacements in the last 30 seconds. Only one stream opens at a time. The old stream continues sending while its replacement opens. The slot sends its next due batch on the new stream and switches after that batch is acknowledged; the old stream drains in the background. The slot keeps the same schedule and sequence. A failed open leaves the old stream sending. If the SDK rejects the probe batch or fails its acknowledgment, the old stream sends those same records, so the sequence has no gap; the probe is not counted as sent or failed. If the run ends before the probe is acknowledged, the batch stays tracked on the draining new stream.

## Log content

With `--content logs`, each payload is one log entry in plain words, separated by spaces or punctuation so that term search finds them:

    Warning [1a998baf-d493-49f5-ac4b-5fc8f60e06a8] Auth.Client: Queue "email-out" depth is 75614 messages, oldest message age 820 s, 53 consumers status=204 outcome=deferred elapsed_ms=80440 ...

- **Level** first: `Warning` 95.95%, `Information` 4%, `Error` 0.05%. The word `error` (any case) appears only in `Error` entries.
- **Correlation GUID**, new for every record.
- **Message** from 12 invented templates (HTTP calls, token refresh, compression, queues, file downloads, caches, retries, connection pools, disks, configuration, jobs, throttling) with varying numbers, 130 component names and `example.*` URLs. `Error` entries carry an exception type and a multi-line stack trace.
- **Context** as `key=value` pairs fills the entry to exactly `--record-size` JSON bytes; a long message is truncated instead. Quotes, backslashes and line breaks are JSON-escaped, and the escapes count toward the size. Protobuf carries the same text, unescaped.

The messages and context are rendered once at startup; each record only adds a GUID and copies. To compare generation speed with `random` on a given machine:

    cargo test --release generation_throughput -- --ignored --nocapture

## Run on the scale set (Cloud Shell)

`run.sh` targets every **running** VM of the scale set, so the number of started VMs sets the scale of a test.

    cp bench.env.example bench.env    # fill in

Smoke test on one VM:

    az vmss list-instances -g <resource-group> -n <scale-set> --query "[].instanceId" -o tsv
    az vmss start -g <resource-group> -n <scale-set> --instance-ids <one-instance-id>
    bash scripts/reset-table.sh
    # run-id, total MB/min, streams per VM, duration, record bytes, max in-flight batches, stream lifetime, format, content
    bash scripts/run.sh smoke-1 1 1 1m 1000
    bash scripts/status.sh
    az vmss deallocate -g <resource-group> -n <scale-set>

Full test:

    az vmss start -g <resource-group> -n <scale-set>
    bash scripts/reset-table.sh
    bash scripts/run.sh test-1 600 4 10m 1000 128 2m protobuf logs
    bash scripts/status.sh
    bash scripts/table-files.sh 60    # optional, Ctrl-C to stop
    az vmss deallocate -g <resource-group> -n <scale-set>