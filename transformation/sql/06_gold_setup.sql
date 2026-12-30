-- Stage 3.2 additive migration. Run entire file in vision-ai Query Tool.
BEGIN;
DO $guard$
BEGIN
    IF current_database() <> 'vision-ai' THEN
        RAISE EXCEPTION 'Connect to vision-ai first';
    END IF;
END;
$guard$;
ALTER TABLE audit.ingestion_log
    ADD COLUMN IF NOT EXISTS gold_attempt_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS gold_last_attempt_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS gold_last_error TEXT;

DO $checks$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid='audit.ingestion_log'::regclass AND conname='ck_gold_attempt_count'
    ) THEN
        ALTER TABLE audit.ingestion_log ADD CONSTRAINT ck_gold_attempt_count
            CHECK (gold_attempt_count >= 0);
    END IF;
END;
$checks$;

-- Read-only dashboard-friendly views. These do not store additional fact rows.
CREATE OR REPLACE VIEW gold.v_hourly_kpi AS
SELECT service_name,hour_bucket_ts,
       hour_bucket_ts AT TIME ZONE 'Asia/Kolkata' AS hour_bucket_ist,
       observed_slots,12 AS expected_slots,
       round(100.0*observed_slots/12,2) AS slot_coverage_pct,
       total_cases,failures,total_cases-failures AS successful_cases,
       failure_rate_pct,
       round(100.0*(total_cases-failures)/NULLIF(total_cases,0),4) AS success_rate_pct,
       weighted_avg_trt_ms,max_slot_p95_trt_ms,refreshed_at
FROM gold.hourly_kpi;

CREATE OR REPLACE VIEW gold.v_daily_kpi AS
SELECT service_name,slot_date,observed_slots,288 AS expected_slots,
       round(100.0*observed_slots/288,2) AS slot_coverage_pct,
       total_cases,failures,total_cases-failures AS successful_cases,
       failure_rate_pct,
       round(100.0*(total_cases-failures)/NULLIF(total_cases,0),4) AS success_rate_pct,
       weighted_avg_trt_ms,max_slot_p95_trt_ms,refreshed_at
FROM gold.daily_kpi;

-- Freshness relative to latest *published event-time*, not wall clock.
-- Expected services with no Silver record appear as UNKNOWN / NO_DATA.
CREATE OR REPLACE VIEW gold.v_application_health AS
WITH services(service_name) AS (
    VALUES ('kyc-wrapper'),('banking-wrapper'),('photo-match'),
           ('URBAN Gen AI API_OCR'),('RURAL Gen AI API_OCR')
), reference AS (
    SELECT max(latest_slot_ts) AS reference_slot_ts FROM gold.application_health
)
SELECT e.service_name,h.latest_slot_ts,
       h.latest_slot_ts AT TIME ZONE 'Asia/Kolkata' AS latest_slot_ist,
       r.reference_slot_ts,
       round(extract(epoch FROM (r.reference_slot_ts-h.latest_slot_ts))/60,2) AS event_lag_minutes,
       CASE WHEN h.latest_slot_ts IS NULL THEN 'NO_DATA'
            WHEN h.latest_slot_ts<r.reference_slot_ts THEN 'BEHIND'
            ELSE 'ALIGNED' END AS freshness_status,
       h.total_cases,h.failures,h.total_cases-h.failures AS successful_cases,
       h.failure_rate_pct,h.avg_trt_ms,h.p95_trt_ms,
       coalesce(h.health_status,'UNKNOWN') AS health_status,
       coalesce(h.status_reason,'No validated Silver slot has been published') AS status_reason,
       h.refreshed_at
FROM services e CROSS JOIN reference r
LEFT JOIN gold.application_health h USING(service_name);

COMMIT;
