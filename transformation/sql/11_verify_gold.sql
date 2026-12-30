-- Read-only reconciliation. Pause pipeline workers for a stable final comparison.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL TIME ZONE 'Asia/Kolkata';

-- 1. Coverage and ledger. For a full 365-day backfill: 8,760 hours and 365 days
-- per service; aggregate counts increase with live slots.
SELECT service_name,count(*) AS silver_slots,min(slot_bucket_ts),max(slot_bucket_ts)
FROM silver.application_metrics GROUP BY service_name ORDER BY service_name;

SELECT service_name,count(*) AS hourly_rows,min(hour_bucket_ts),max(hour_bucket_ts)
FROM gold.hourly_kpi GROUP BY service_name ORDER BY service_name;

SELECT service_name,count(*) AS daily_rows,min(slot_date),max(slot_date)
FROM gold.daily_kpi GROUP BY service_name ORDER BY service_name;

SELECT source_kind,stream_mode,
       count(*) FILTER (WHERE silver_processed_at IS NOT NULL) AS silver_files,
       count(*) FILTER (WHERE silver_gold_processed_at IS NOT NULL) AS gold_files,
       count(*) FILTER (WHERE silver_processed_at IS NOT NULL AND silver_gold_processed_at IS NULL) AS pending_gold,
       count(*) FILTER (WHERE gold_last_error IS NOT NULL) AS error_files
FROM audit.ingestion_log WHERE status='loaded'
GROUP BY source_kind,stream_mode ORDER BY source_kind,stream_mode;

-- 2. Whole Silver reconciliation. Expect hourly_mismatches = 0 after catch-up.
WITH expected AS (
    SELECT service_name,
           date_trunc('hour',slot_bucket_ts AT TIME ZONE 'Asia/Kolkata')
               AT TIME ZONE 'Asia/Kolkata' AS hour_bucket_ts,
           count(*) AS observed_slots,sum(total_cases) AS total_cases,sum(failures) AS failures,
           round(100.0*sum(failures)/NULLIF(sum(total_cases),0),4) AS failure_rate_pct,
           round(sum(avg_trt_ms*total_cases)/NULLIF(sum(total_cases),0),2) AS weighted_avg_trt_ms,
           max(p95_trt_ms) AS max_slot_p95_trt_ms
    FROM silver.application_metrics GROUP BY 1,2
)
SELECT count(*) AS hourly_mismatches
FROM expected e FULL JOIN gold.hourly_kpi g USING(service_name,hour_bucket_ts)
WHERE ROW(e.observed_slots,e.total_cases,e.failures,e.failure_rate_pct,
          e.weighted_avg_trt_ms,e.max_slot_p95_trt_ms)
   IS DISTINCT FROM ROW(g.observed_slots,g.total_cases,g.failures,g.failure_rate_pct,
          g.weighted_avg_trt_ms,g.max_slot_p95_trt_ms);

-- 3. Expect daily_mismatches = 0 after catch-up.
WITH expected AS (
    SELECT service_name,slot_date,count(*) AS observed_slots,
           sum(total_cases) AS total_cases,sum(failures) AS failures,
           round(100.0*sum(failures)/NULLIF(sum(total_cases),0),4) AS failure_rate_pct,
           round(sum(avg_trt_ms*total_cases)/NULLIF(sum(total_cases),0),2) AS weighted_avg_trt_ms,
           max(p95_trt_ms) AS max_slot_p95_trt_ms
    FROM silver.application_metrics GROUP BY 1,2
)
SELECT count(*) AS daily_mismatches
FROM expected e FULL JOIN gold.daily_kpi g USING(service_name,slot_date)
WHERE ROW(e.observed_slots,e.total_cases,e.failures,e.failure_rate_pct,
          e.weighted_avg_trt_ms,e.max_slot_p95_trt_ms)
   IS DISTINCT FROM ROW(g.observed_slots,g.total_cases,g.failures,g.failure_rate_pct,
          g.weighted_avg_trt_ms,g.max_slot_p95_trt_ms);

-- 4. Latest-slot reconciliation; expect 0. Health policy itself is tested
-- by the Python rule unit tests and rollback integration smoke test.
WITH expected AS (
    SELECT DISTINCT ON(service_name) service_name,slot_bucket_ts,total_cases,failures,
           failure_rate_pct,avg_trt_ms,p95_trt_ms
    FROM silver.application_metrics ORDER BY service_name,slot_bucket_ts DESC
)
SELECT count(*) AS health_mismatches
FROM expected e FULL JOIN gold.application_health g USING(service_name)
WHERE ROW(e.slot_bucket_ts,e.total_cases,e.failures,e.failure_rate_pct,e.avg_trt_ms,e.p95_trt_ms)
   IS DISTINCT FROM ROW(g.latest_slot_ts,g.total_cases,g.failures,g.failure_rate_pct,g.avg_trt_ms,g.p95_trt_ms);

-- 5. Dashboard previews and watermark.
SELECT * FROM gold.v_application_health ORDER BY service_name;
SELECT * FROM gold.v_hourly_kpi ORDER BY hour_bucket_ts DESC,service_name LIMIT 15;
SELECT * FROM gold.v_daily_kpi ORDER BY slot_date DESC,service_name LIMIT 15;
SELECT * FROM audit.pipeline_watermark WHERE pipeline_name='silver_to_gold' ORDER BY stream_key;
COMMIT;
