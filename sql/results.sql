-- Results for one run. Use the PRO serverless warehouse, not the Real-time one.
-- Parameters: :run_id (string), :record_size (bytes, as passed to the emitter).
--
-- Latency = Delta commit time - event_time. The commit that last changed each row comes from
-- row tracking (_metadata.row_commit_version); rows are only inserted, so compaction should
-- not change it.
-- event_time is the instant the record was DUE, so emitter delays count as latency.
-- Run this soon after the test: DESCRIBE HISTORY only goes back as far as log retention.

-- 1. Per minute: volume and latency
WITH commits AS (
  SELECT version, timestamp AS commit_time
  FROM (DESCRIBE HISTORY vpdbx.zerobus.events)
),
events AS (
  SELECT event_time, _metadata.row_commit_version AS version
  FROM vpdbx.zerobus.events
  WHERE event_type = :run_id
),
latencies AS (
  SELECT
    e.event_time,
    unix_millis(c.commit_time) - unix_millis(e.event_time) AS latency_ms
  FROM events e
  LEFT JOIN commits c ON c.version = e.version
)
SELECT
  date_trunc('MINUTE', event_time)                   AS time_bucket,
  count(*)                                           AS records,
  count(*) * CAST(:record_size AS BIGINT) / 1e6      AS mb_per_minute,
  count(*) * CAST(:record_size AS BIGINT) * 60 / 1e9 AS gb_per_hour,
  percentile_approx(latency_ms, 0.50)                AS p50_ms,
  percentile_approx(latency_ms, 0.95)                AS p95_ms,
  percentile_approx(latency_ms, 0.99)                AS p99_ms,
  max(latency_ms)                                    AS max_ms,
  count_if(latency_ms IS NULL)                       AS records_without_commit
FROM latencies
GROUP BY ALL
ORDER BY time_bucket;

-- 2. Whole run: compare records with the emitters' acked_records.
--    More rows than acked means at-least-once duplicates or late acks.
SELECT
  count(*)        AS records,
  min(event_time) AS min_event_time,
  max(event_time) AS max_event_time
FROM vpdbx.zerobus.events
WHERE event_type = :run_id;

-- 3. Per minute: commits and active data files, to see how fragmented the table gets.
--    Rebuilt from the history: files added minus files removed by each commit, summed from
--    version 0. Exact only if scripts/reset-table.sh recreated the table before the run.
--    Covers every commit, including maintenance such as OPTIMIZE, not only :run_id.
WITH history AS (
  SELECT
    version,
    timestamp,
    operation,
    CAST(coalesce(operationMetrics['numAddedFiles'], operationMetrics['numFiles'], '0') AS BIGINT)
      AS files_added,
    CAST(coalesce(operationMetrics['numRemovedFiles'], '0') AS BIGINT) AS files_removed
  FROM (DESCRIBE HISTORY vpdbx.zerobus.events)
),
running AS (
  SELECT *, sum(files_added - files_removed) OVER (ORDER BY version) AS active_files
  FROM history
)
SELECT
  date_trunc('MINUTE', timestamp)           AS time_bucket,
  count(*)                                  AS commits,
  sum(files_added)                          AS files_added,
  sum(files_removed)                        AS files_removed,
  max_by(active_files, version)             AS active_files_at_end,
  array_join(array_sort(collect_set(operation)), ',') AS operations
FROM running
GROUP BY ALL
ORDER BY time_bucket;

-- 4. Now: numFiles should match the last active_files_at_end above.
--    scripts/table-files.sh also counts the blobs in the table folder.
DESCRIBE DETAIL vpdbx.zerobus.events;

-- 5. Runs with --content logs only: records per level, from the first word of payload.
--    The emitter draws about 95.95% Warning, 4% Information and 0.05% Error.
SELECT
  split_part(payload, ' ', 1)                         AS level,
  count(*)                                            AS records,
  round(100 * count(*) / sum(count(*)) OVER (), 3)    AS percent
FROM vpdbx.zerobus.events
WHERE event_type = :run_id
GROUP BY ALL
ORDER BY records DESC;