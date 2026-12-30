-- Stage 2.2 | Read-only verification, run in vision-ai Query Tool.
SET TIME ZONE 'Asia/Kolkata';

-- File-level outcomes: after clean historical ingestion, 5 loaded files,
-- 525600 rows_read, 525600 rows_bronze, 0 rows_quarantined.
SELECT source_kind, stream_mode, status, count(*) AS files,
       sum(expected_rows) AS expected_rows, sum(rows_read) AS rows_read,
       sum(rows_bronze) AS rows_bronze, sum(rows_quarantined) AS rows_quarantined
FROM audit.ingestion_log
GROUP BY source_kind, stream_mode, status
ORDER BY source_kind, stream_mode, status;

-- Bronze counts and timestamp bounds by source application and mode.
SELECT a.service_name AS manifest_service, a.stream_mode,
       count(*) AS bronze_rows, min(b.slot_bucket_ts) AS first_slot,
       max(b.slot_bucket_ts) AS last_slot
FROM bronze.application_metrics b
JOIN audit.ingestion_log a ON a.file_id = b.file_id
GROUP BY a.service_name, a.stream_mode
ORDER BY a.service_name, a.stream_mode;

-- Reconcile database facts with the ledger. Expected: NO rows returned.
WITH b AS (
    SELECT file_id, count(*) AS actual_bronze
    FROM bronze.application_metrics GROUP BY file_id
), q AS (
    SELECT file_id, count(*) AS actual_quarantine
    FROM audit.quarantine WHERE rejected_stage='ingestion' GROUP BY file_id
)
SELECT a.source_path, a.expected_rows, a.rows_read, a.rows_bronze,
       coalesce(b.actual_bronze,0) AS actual_bronze, a.rows_quarantined,
       coalesce(q.actual_quarantine,0) AS actual_quarantine
FROM audit.ingestion_log a
LEFT JOIN b USING(file_id)
LEFT JOIN q USING(file_id)
WHERE a.status='loaded'
  AND (a.rows_read <> a.expected_rows
       OR a.rows_bronze <> coalesce(b.actual_bronze,0)
       OR a.rows_quarantined <> coalesce(q.actual_quarantine,0)
       OR a.rows_read <> coalesce(b.actual_bronze,0)+coalesce(q.actual_quarantine,0));

-- Physical file/row duplicates must never occur. Expected: NO rows returned.
SELECT file_id, source_row_number, count(*)
FROM bronze.application_metrics
GROUP BY file_id, source_row_number
HAVING count(*) > 1;

-- Logical duplicate events can legitimately occur in Bronze (revisions).
-- They are intentionally NOT eliminated until Silver.
SELECT event_id, count(*) AS bronze_versions
FROM bronze.application_metrics
WHERE event_id IS NOT NULL
GROUP BY event_id HAVING count(*) > 1
ORDER BY bronze_versions DESC LIMIT 20;

-- Example source lineage + product-specific telemetry.
SELECT b.event_id, b.service_name, b.slot_bucket_ts, b.total_cases, b.failures,
       b.telemetry, a.source_path, b.source_row_number
FROM bronze.application_metrics b
JOIN audit.ingestion_log a USING(file_id)
ORDER BY b.bronze_id DESC LIMIT 10;

-- Failed/unprocessed source files (investigate before continuing).
SELECT source_path, status, attempt_count, last_error, updated_at
FROM audit.ingestion_log WHERE status <> 'loaded'
ORDER BY updated_at DESC;

SELECT pipeline_name, stream_key, last_event_ts, last_bronze_id, last_success_at
FROM audit.pipeline_watermark ORDER BY pipeline_name, stream_key;

SELECT rejected_stage, reason_codes, count(*) AS rejected_rows
FROM audit.quarantine GROUP BY rejected_stage, reason_codes;

-- On a clean initial Stage 2.2, Silver and Gold remain empty.
SELECT 'bronze.application_metrics' AS table_name, count(*) AS row_count FROM bronze.application_metrics
UNION ALL SELECT 'silver.application_metrics',count(*) FROM silver.application_metrics
UNION ALL SELECT 'gold.hourly_kpi',count(*) FROM gold.hourly_kpi
UNION ALL SELECT 'gold.daily_kpi',count(*) FROM gold.daily_kpi
UNION ALL SELECT 'gold.application_health',count(*) FROM gold.application_health;
