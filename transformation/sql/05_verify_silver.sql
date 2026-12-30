-- Read-only checks. Run individual SELECTs in pgAdmin connected to vision-ai.
SET TIME ZONE 'Asia/Kolkata';

-- File-level reconciliation and the separate Gold backlog.
SELECT source_kind, stream_mode,
       count(*) FILTER (WHERE status='loaded') AS bronze_loaded_files,
       count(*) FILTER (WHERE status='loaded' AND silver_processed_at IS NULL) AS silver_pending_files,
       count(*) FILTER (WHERE silver_processed_at IS NOT NULL) AS silver_processed_files,
       sum(rows_bronze) FILTER (WHERE silver_processed_at IS NOT NULL) AS bronze_rows_processed,
       sum(silver_rows_inserted) AS inserted,
       sum(silver_rows_updated) AS updated,
       sum(silver_rows_skipped) AS skipped,
       sum(silver_rows_quarantined) AS silver_quarantine,
       sum(silver_rows_repaired) AS repaired,
       sum(silver_late_inserts) AS late_inserts,
       count(*) FILTER (WHERE silver_processed_at IS NOT NULL AND silver_gold_processed_at IS NULL)
           AS gold_pending_files
FROM audit.ingestion_log
GROUP BY source_kind,stream_mode
ORDER BY source_kind,stream_mode;

-- Reconciliation mismatches: expect zero rows returned.
WITH q AS (
    SELECT file_id,count(*) AS actual_rejected
    FROM audit.quarantine WHERE rejected_stage='silver' GROUP BY file_id
)
SELECT a.source_path,a.rows_bronze,a.silver_rows_inserted,a.silver_rows_updated,
       a.silver_rows_skipped,a.silver_rows_quarantined,coalesce(q.actual_rejected,0) AS actual_rejected
FROM audit.ingestion_log a LEFT JOIN q USING(file_id)
WHERE a.silver_processed_at IS NOT NULL
  AND (a.rows_bronze <> a.silver_rows_inserted+a.silver_rows_updated
                         +a.silver_rows_skipped+a.silver_rows_quarantined
       OR a.silver_rows_quarantined <> coalesce(q.actual_rejected,0));

-- Counts and event-time bounds per application.
SELECT service_name,count(*) AS silver_rows,min(slot_bucket_ts) AS first_slot,
       max(slot_bucket_ts) AS latest_slot
FROM silver.application_metrics GROUP BY service_name ORDER BY service_name;

-- No duplicate logical event/business grain: expect zero rows each.
SELECT event_id,count(*) FROM silver.application_metrics
GROUP BY event_id HAVING count(*)>1;
SELECT service_name,slot_bucket_ts,count(*) FROM silver.application_metrics
GROUP BY service_name,slot_bucket_ts HAVING count(*)>1;

-- Silver failure rate is calculated from counts. Expect zero rows.
SELECT event_id,total_cases,failures,failure_rate_pct
FROM silver.application_metrics
WHERE failure_rate_pct IS DISTINCT FROM round(100.0*failures/NULLIF(total_cases,0),4);

-- Traceability: current winning revision and its original source path.
SELECT s.service_name,s.event_id,s.slot_bucket_ts,s.ingested_at,
       s.total_cases,s.failures,s.failure_rate_pct,s.source_bronze_id,
       a.source_path,b.source_row_number,b.failure_rate_pct AS original_source_rate
FROM silver.application_metrics s
JOIN bronze.application_metrics b ON b.bronze_id=s.source_bronze_id
JOIN audit.ingestion_log a ON a.file_id=b.file_id
ORDER BY s.slot_bucket_ts DESC LIMIT 20;

-- Most recently rejected rows and any file errors.
SELECT q.rejected_at,a.source_path,q.source_row_number,q.reason_codes,q.error_detail
FROM audit.quarantine q
JOIN audit.ingestion_log a USING(file_id)
WHERE q.rejected_stage='silver'
ORDER BY q.rejected_at DESC LIMIT 30;

SELECT source_path,silver_attempt_count,silver_last_error
FROM audit.ingestion_log
WHERE silver_last_error IS NOT NULL AND silver_processed_at IS NULL
ORDER BY file_id;

SELECT pipeline_name,stream_key,last_event_ts,last_bronze_id,last_success_at
FROM audit.pipeline_watermark ORDER BY pipeline_name,stream_key;

-- Gold should still be empty after Stage 3.1 on a fresh project.
SELECT 'bronze.application_metrics' AS table_name,count(*) AS row_count FROM bronze.application_metrics
UNION ALL SELECT 'silver.application_metrics',count(*) FROM silver.application_metrics
UNION ALL SELECT 'gold.hourly_kpi',count(*) FROM gold.hourly_kpi
UNION ALL SELECT 'gold.daily_kpi',count(*) FROM gold.daily_kpi
UNION ALL SELECT 'gold.application_health',count(*) FROM gold.application_health;
