-- OPTIONAL: run the WHOLE file after 01. Uses synthetic SQL-only demo rows
-- to demonstrate file lineage, duplicates, corrections, checks, and KPI math.
-- All test rows are rolled back. Identity sequences can retain gaps.
BEGIN;
SET LOCAL TIME ZONE 'Asia/Kolkata';

DO $smoke$
DECLARE
    prefix TEXT := '__rollback_smoke__/' || pg_backend_pid()::text || '_' || txid_current()::text || '/';
    test_event UUID := '12c26e64-5823-5d5d-8700-f87a50b60936';
    test_slot TIMESTAMPTZ := TIMESTAMPTZ '2099-01-01 00:00:00+05:30';
    a_file BIGINT;
    b_file BIGINT;
    a_bronze BIGINT;
    bad_bronze BIGINT;
    b_bronze BIGINT;
    candidate BIGINT;
    result_failures INTEGER;
    result_rate NUMERIC;
    rejected BOOLEAN := FALSE;
BEGIN
    IF current_database() <> 'vision-ai' THEN
        RAISE EXCEPTION 'Run this test only in vision-ai';
    END IF;

    -- Two files report the same logical event. These are demo ledger entries,
    -- not references to real files; the entire transaction is rolled back.
    INSERT INTO audit.ingestion_log
        (source_path, file_sha256, source_format, source_kind, stream_mode,
         batch_id, service_name, file_size_bytes, expected_rows,
         rows_read, rows_bronze, status, attempt_count, completed_at)
    VALUES
        (prefix || 'first.jsonl', repeat('a',64), 'jsonl','backfill','historical',
         'demo-original','kyc-wrapper',100,2,2,2,'loaded',1,clock_timestamp())
    RETURNING file_id INTO a_file;

    INSERT INTO audit.ingestion_log
        (source_path, file_sha256, source_format, source_kind, stream_mode,
         batch_id, service_name, file_size_bytes, expected_rows,
         rows_read, rows_bronze, status, attempt_count, completed_at)
    VALUES
        (prefix || 'correction.jsonl', repeat('b',64), 'jsonl','live','simulation',
         'demo-correction','kyc-wrapper',50,1,1,1,'loaded',1,clock_timestamp())
    RETURNING file_id INTO b_file;

    INSERT INTO bronze.application_metrics (
        file_id, source_row_number, event_id, slot_date, slot_bucket_ts,
        timeslot_fmt, interval_minutes, service_name, channel, product,
        process_name, sub_process, total_cases, failures, failure_rate_pct,
        avg_trt_ms, p95_trt_ms, top_error_code, ingested_at, telemetry
    ) VALUES (
        a_file, 1, test_event, DATE '2099-01-01', test_slot,
        '01-99, 00:00', 5, 'kyc-wrapper','DIGITAL','KYC',
        'ONBOARDING','IDENTITY_VERIFY',100,2,2,500,900,'OTP_TIMEOUT',
        test_slot + INTERVAL '6 minutes', '{"otp_timeout_cnt":2}'::jsonb
    ) RETURNING bronze_id INTO a_bronze;

    -- Invalid business value still lands in Bronze so Silver can reject it.
    INSERT INTO bronze.application_metrics (
        file_id, source_row_number, event_id, slot_date, slot_bucket_ts,
        timeslot_fmt, interval_minutes, service_name, channel, product,
        process_name, sub_process, total_cases, failures, failure_rate_pct,
        avg_trt_ms, p95_trt_ms, top_error_code, ingested_at, telemetry
    ) VALUES (
        a_file, 2, test_event, DATE '2099-01-01', test_slot,
        '01-99, 00:00',5,'kyc-wrapper','DIGITAL','KYC',
        'ONBOARDING','IDENTITY_VERIFY',100,101,101,500,900,'OTP_TIMEOUT',
        test_slot + INTERVAL '6 minutes', '{}'::jsonb
    ) RETURNING bronze_id INTO bad_bronze;

    INSERT INTO bronze.application_metrics (
        file_id, source_row_number, event_id, slot_date, slot_bucket_ts,
        timeslot_fmt, interval_minutes, service_name, channel, product,
        process_name, sub_process, total_cases, failures, failure_rate_pct,
        avg_trt_ms, p95_trt_ms, top_error_code, ingested_at, telemetry
    ) VALUES (
        b_file, 1, test_event, DATE '2099-01-01', test_slot,
        '01-99, 00:00',5,'kyc-wrapper','DIGITAL','KYC',
        'ONBOARDING','IDENTITY_VERIFY',100,5,5,600,1000,'OTP_TIMEOUT',
        test_slot + INTERVAL '16 minutes', '{"otp_timeout_cnt":5}'::jsonb
    ) RETURNING bronze_id INTO b_bronze;

    INSERT INTO audit.quarantine (
        file_id, source_row_number, bronze_id, rejected_stage,
        reason_codes, error_detail, raw_record
    ) VALUES (
        a_file, 2, bad_bronze, 'silver', ARRAY['FAILURES_GT_TOTAL'],
        'SQL-only illustrative rejected row', jsonb_build_object('total_cases',100,'failures',101)
    );

    -- Three operations: original, newer correction, stale original replay.
    -- In the real pipeline first validate incoming Bronze rows, and resolve
    -- duplicates WITHIN a batch before executing one set-based upsert.
    FOREACH candidate IN ARRAY ARRAY[a_bronze, b_bronze, a_bronze]
    LOOP
        INSERT INTO silver.application_metrics AS target (
            event_id, slot_date, slot_bucket_ts, timeslot_fmt, interval_minutes,
            service_name, channel, product, process_name, sub_process,
            total_cases, failures, avg_trt_ms, p95_trt_ms, top_error_code,
            ingested_at, telemetry, source_bronze_id
        )
        SELECT event_id, slot_date, slot_bucket_ts, timeslot_fmt, interval_minutes,
               service_name, channel, product, process_name, sub_process,
               total_cases, failures, avg_trt_ms, p95_trt_ms, top_error_code,
               ingested_at, telemetry, bronze_id
        FROM bronze.application_metrics
        WHERE bronze_id = candidate
        ON CONFLICT (event_id) DO UPDATE SET
            total_cases = EXCLUDED.total_cases,
            failures = EXCLUDED.failures,
            avg_trt_ms = EXCLUDED.avg_trt_ms,
            p95_trt_ms = EXCLUDED.p95_trt_ms,
            top_error_code = EXCLUDED.top_error_code,
            ingested_at = EXCLUDED.ingested_at,
            telemetry = EXCLUDED.telemetry,
            source_bronze_id = EXCLUDED.source_bronze_id,
            silver_updated_at = clock_timestamp()
        WHERE EXCLUDED.ingested_at > target.ingested_at
          AND EXCLUDED.service_name = target.service_name
          AND EXCLUDED.slot_bucket_ts = target.slot_bucket_ts
          AND EXCLUDED.channel = target.channel
          AND EXCLUDED.product = target.product
          AND EXCLUDED.process_name = target.process_name
          AND EXCLUDED.sub_process = target.sub_process;
    END LOOP;

    SELECT failures, failure_rate_pct INTO result_failures, result_rate
    FROM silver.application_metrics WHERE event_id = test_event;

    IF result_failures IS DISTINCT FROM 5 OR result_rate IS DISTINCT FROM 5.0000 THEN
        RAISE EXCEPTION 'Correction/stale replay smoke test failed';
    END IF;
    IF (SELECT count(*) FROM bronze.application_metrics WHERE event_id=test_event) <> 3 THEN
        RAISE EXCEPTION 'Bronze lineage smoke test failed';
    END IF;

    -- Verify Silver constraints reject a bad update; the exception sub-block
    -- rolls back that attempted update.
    BEGIN
        UPDATE silver.application_metrics SET failures = 101 WHERE event_id = test_event;
    EXCEPTION WHEN check_violation THEN
        rejected := TRUE;
    END;
    IF NOT rejected THEN
        RAISE EXCEPTION 'Silver check constraint did not reject invalid failure count';
    END IF;

    INSERT INTO gold.hourly_kpi
        (service_name, hour_bucket_ts, observed_slots, total_cases, failures,
         weighted_avg_trt_ms, max_slot_p95_trt_ms)
    SELECT service_name,
           date_trunc('hour', slot_bucket_ts AT TIME ZONE 'Asia/Kolkata') AT TIME ZONE 'Asia/Kolkata',
           count(*)::smallint, sum(total_cases), sum(failures),
           round(sum(avg_trt_ms * total_cases) / NULLIF(sum(total_cases),0), 2),
           max(p95_trt_ms)
    FROM silver.application_metrics WHERE event_id = test_event
    GROUP BY 1,2;

    INSERT INTO gold.daily_kpi
        (service_name, slot_date, observed_slots, total_cases, failures,
         weighted_avg_trt_ms, max_slot_p95_trt_ms)
    SELECT service_name, slot_date, count(*)::smallint, sum(total_cases), sum(failures),
           round(sum(avg_trt_ms * total_cases) / NULLIF(sum(total_cases),0), 2),
           max(p95_trt_ms)
    FROM silver.application_metrics WHERE event_id = test_event GROUP BY 1,2;

    INSERT INTO gold.application_health
        (service_name, latest_slot_ts, total_cases, failures, avg_trt_ms, p95_trt_ms)
    SELECT service_name, slot_bucket_ts, total_cases, failures, avg_trt_ms, p95_trt_ms
    FROM silver.application_metrics WHERE event_id = test_event
    ON CONFLICT (service_name) DO UPDATE SET
        latest_slot_ts = EXCLUDED.latest_slot_ts,
        total_cases = EXCLUDED.total_cases,
        failures = EXCLUDED.failures,
        avg_trt_ms = EXCLUDED.avg_trt_ms,
        p95_trt_ms = EXCLUDED.p95_trt_ms,
        health_status = 'UNKNOWN',
        status_reason = NULL,
        refreshed_at = clock_timestamp();

    INSERT INTO audit.pipeline_watermark
        (pipeline_name, stream_key, last_event_ts, last_bronze_id, last_success_at)
    VALUES ('__rollback_smoke__','kyc-wrapper',test_slot,b_bronze,clock_timestamp())
    ON CONFLICT (pipeline_name, stream_key) DO UPDATE SET
        last_event_ts = EXCLUDED.last_event_ts,
        last_bronze_id = EXCLUDED.last_bronze_id,
        last_success_at = EXCLUDED.last_success_at,
        updated_at = clock_timestamp();

    UPDATE audit.ingestion_log
    SET silver_gold_processed_at=clock_timestamp(), updated_at=clock_timestamp()
    WHERE file_id IN (a_file,b_file);

    IF (SELECT failure_rate_pct FROM gold.hourly_kpi
        WHERE service_name='kyc-wrapper' AND hour_bucket_ts=test_slot) IS DISTINCT FROM 5.0000
       OR (SELECT failure_rate_pct FROM gold.daily_kpi
        WHERE service_name='kyc-wrapper' AND slot_date=DATE '2099-01-01') IS DISTINCT FROM 5.0000 THEN
        RAISE EXCEPTION 'Gold aggregate smoke test failed';
    END IF;

    RAISE NOTICE 'PASS: 3 Bronze versions, 1 Silver current event, 1 quarantine, Gold rate 5%%; stale replay ignored.';
END;
$smoke$;

ROLLBACK;
