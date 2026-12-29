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
