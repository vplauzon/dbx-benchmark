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
| `sql/results.sql` | Volume, latency and data files per minute for a run |

## How the load works

- **Open loop.** Record N is due at `start + N / rate`, and that due time is its `event_time`. If the emitter or Zerobus falls behind, latency rises; the delay is not hidden.
- **Record size** is the full serialized JSON record. 1 MB = 1,000,000 bytes.
- **Batches.** Every 100 ms each stream hands off what is due, in batches of up to 1 MB.
- **Failures** are counted and not replayed. The SDK's own reconnects do resend unacknowledged batches, so the table can hold duplicates.
- **Run ID** is stored in `event_type`, so a query can isolate a run without a schema change.

## Metrics

One JSON line on stdout every 10 seconds, then a `summary` line. Key fields:

| Field | Meaning |
|---|---|
| `acked_mb_per_min` | Durable throughput |
| `lag_records` | Due but not yet handed to the SDK. Steady growth means the target is not met |
| `ack_ms_p50` / `p95` / `p99` | Hand-off to durability ack. This is **not** end-to-end latency; use `sql/results.sql` for that |
| `failed_records` | Never acknowledged |

## Table fragmentation

Small commits from many streams create many small files. Two views of it:

- `sql/results.sql` query 3: commits, files added and removed, and active data files per minute, rebuilt from `DESCRIBE HISTORY`. Query 4 (`DESCRIBE DETAIL`) gives the current `numFiles` to check it against.
- `scripts/table-files.sh [interval]`: one JSON line per sample with `active_files` (from `DESCRIBE DETAIL`) and `blobs`, the physical count in the table folder. `blobs` also includes `_delta_log` and data files removed but not yet vacuumed.

## Between tests

`scripts/reset-table.sh` drops and recreates the table (same schema, clustering, properties and grant), then deletes the old table folder in storage. Every test therefore starts at version 0 with an empty folder. Unity Catalog would otherwise keep a dropped managed table's files for days.

## Build

    cargo test
    cargo build --release

Commit `Cargo.lock`: CI and releases build with `--locked`.

Prebuilt Linux x86_64 binaries (Ubuntu 24.04, glibc), no build needed:

- **Latest `main`**: every push to `main` (or Actions → **Publish latest binaries** → **Run workflow**) replaces the `latest` prerelease (`.github/workflows/latest.yml`):
  `https://github.com/vplauzon/dbx-benchmark/releases/download/latest/dbx-emitter-linux-x86_64.tar.gz` and `.sha256`
- **Fixed version**: Actions → **Release** → **Run workflow** with a version such as `v0.1.0` (or push a `v*` tag) publishes a release (`.github/workflows/release.yml`).

`EMITTER_RELEASE` in `bench.env` picks which one the nodes install.

## Emitter options

`dbx-emitter --help` prints the same list. Every flag can also be set with the environment variable shown. The source of truth is `emitter/src/config.rs`.

| Flag | Env var | Default | Meaning |
|---|---|---|---|
| `--endpoint` | `ZEROBUS_ENDPOINT` | required | Zerobus endpoint, `<workspace-id>.zerobus.<region>.azuredatabricks.net` |
| `--workspace-url` | `DATABRICKS_WORKSPACE_URL` | required | `https://adb-<id>.<n>.azuredatabricks.net` |
| `--table` | `ZEROBUS_TABLE` | required | `catalog.schema.table` |
| `--client-id` | `ZEROBUS_CLIENT_ID` | | Service principal client ID |
| `--client-secret` | `ZEROBUS_CLIENT_SECRET` | | Service principal secret. With `--client-id`, Key Vault is not used |
| `--key-vault-url` | `KEY_VAULT_URL` | | Key Vault holding `zerobus-client-id` and `zerobus-client-secret` |
| `--managed-identity-client-id` | `MANAGED_IDENTITY_CLIENT_ID` | | User-assigned identity used to read Key Vault |
| `--run-id` | `RUN_ID` | required | Written to `event_type` so SQL can isolate a run |
| `--node` | `NODE_NAME` | required | Node name in metrics and `device_id` prefix |
| `--target-mb-per-min` | `TARGET_MB_PER_MIN` | required | Target for this process (1 MB = 1,000,000 bytes) |
| `--record-size` | `RECORD_SIZE` | 1000 | Serialized JSON bytes per record |
| `--streams` | `STREAMS` | 1 | Concurrent Zerobus streams in this process |
| `--duration` | `DURATION` | 5m | Length of the run, e.g. `90s`, `10m`, `1h30m` |
| `--start-at` | `START_AT` | now | UTC start time, e.g. `2026-12-29T15:00:00Z` (see below) |
| `--batch-interval-ms` | `BATCH_INTERVAL_MS` | 100 | How often each stream hands off due records |
| `--max-batch-bytes` | `MAX_BATCH_BYTES` | 1000000 | Upper bound on one batch (server limit 10 MiB) |
| `--max-inflight-batches` | `MAX_INFLIGHT_BATCHES` | 128 | Unacknowledged batches per stream before hand-off blocks |
| `--devices-per-stream` | `DEVICES_PER_STREAM` | 1000 | Distinct `device_id` values per stream |
| `--metrics-interval-seconds` | `METRICS_INTERVAL_SECONDS` | 10 | Seconds between metrics lines |

## Timing a run

`--start-at` (UTC, e.g. `2026-12-29T15:00:00Z`) and `--duration` (e.g. `90s`, `10m`, `1h`) define one window for every node. Each node opens its streams 10 s before the start time. A node that is ready late starts right away and still stops at start + duration, so the nodes overlap for most of the window and all stop at the same time. A node whose window is already over exits with an error. Without `--start-at`, a node starts as soon as its streams are open.

## Smoke test from a workstation

The service principal credentials come from `--client-id` / `--client-secret` (or the `ZEROBUS_CLIENT_ID` / `ZEROBUS_CLIENT_SECRET` environment variables). Without them, the emitter reads them from Key Vault (`--key-vault-url`) with the VM's managed identity. `run.sh` uses the flags when `bench.env` sets both values, and Key Vault otherwise.

    cargo run --release -- --endpoint <endpoint> --workspace-url <url> --table vpdbx.zerobus.events --client-id <sp-client-id> --client-secret <sp-secret> --run-id smoke-1 --node laptop --target-mb-per-min 1 --duration 1m

## Run on the scale set (Cloud Shell)

    cp bench.env.example bench.env    # fill in
    az vmss start -g <resource-group> -n <scale-set>
    bash scripts/reset-table.sh
    # run-id, total MB/min, streams per VM, duration, record bytes, [start UTC]
    bash scripts/run.sh smoke-2 6 1 2m 1000 2026-12-29T15:00:00Z
    bash scripts/status.sh
    bash scripts/table-files.sh 60    # optional, Ctrl-C to stop
    az vmss deallocate -g <resource-group> -n <scale-set>

Without a start time, `run.sh` picks the next whole minute at least 2 min + 20 s per VM away.
