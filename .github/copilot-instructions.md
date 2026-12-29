# dbx-benchmark

Measures the performance and breaking points of Databricks Zerobus Ingest into a managed Delta table, queried by Lakehouse//RT.
`emitter/` is a Rust open-loop load generator; `scripts/` runs from Azure Cloud Shell.

- This repo is public. Never commit subscription, tenant or workspace IDs, or any secret. Environment values live in `bench.env` (git-ignored).
- Keep docs, comments and commit messages neutral and factual: what is measured and how.
- Keep the load open-loop: `event_time` is when a record was due, not when it was sent. Do not slow the schedule down to match the server.
- Nodes share one window: `--start-at` (UTC) + `--duration`. A late node starts at once and keeps the common end time.
- Every push to `main` republishes the `latest` prerelease (`latest.yml`); its asset URL must stay stable.
- Lost records are counted, not replayed.
- stdout carries only JSON metrics lines; logs go to stderr.
- `event_type` holds the run ID. `sql/results.sql` depends on it.
- Each test starts from a table recreated by `scripts/reset-table.sh` (version 0, empty folder). The file counts in `sql/results.sql` query 3 rely on it. Keep its DDL in sync with the table definition.
- The SDK is `databricks-zerobus-ingest-sdk` 3.5. Check its docs.rs page before using an API; it changes quickly.
- Before finishing a change: `cargo clippy --all-targets` and `cargo test`.
