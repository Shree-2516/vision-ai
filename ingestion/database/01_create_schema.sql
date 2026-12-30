-- Vision AI Stage 2.1 | PostgreSQL 18-compatible DDL
-- Open pgAdmin Query Tool on the existing database "vision-ai".
-- Run THIS WHOLE FILE. Creates 4 schemas and 8 tables; no data loading.
-- Safe to rerun on the identical initial schema; not a schema migration tool.

BEGIN;

DO $guard$
BEGIN
    IF current_database() <> 'vision-ai' THEN
        RAISE EXCEPTION 'Wrong database: %. Connect to vision-ai before running this script.', current_database();
    END IF;
END;
$guard$;

SET LOCAL TIME ZONE 'Asia/Kolkata';

CREATE SCHEMA IF NOT EXISTS audit;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- 1. File ledger: one entry per original source path, NOT per event.
CREATE TABLE IF NOT EXISTS audit.ingestion_log (
    file_id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_path              TEXT NOT NULL UNIQUE,
    file_sha256              TEXT NOT NULL CHECK (file_sha256 ~ '^[a-f0-9]{64}$'),
    source_format            TEXT NOT NULL CHECK (source_format IN ('jsonl','csv','parquet','json','xlsx')),
    source_kind              TEXT NOT NULL CHECK (source_kind IN ('backfill','live')),
    stream_mode              TEXT NOT NULL CHECK (stream_mode IN ('historical','simulation','realtime','quality_demo')),
    batch_id                 TEXT NOT NULL,
    service_name             TEXT NOT NULL CHECK (service_name IN (
        'kyc-wrapper','banking-wrapper','photo-match','URBAN Gen AI API_OCR','RURAL Gen AI API_OCR')),
    staging_path             TEXT,
    file_size_bytes          BIGINT NOT NULL CHECK (file_size_bytes >= 0),
    expected_rows            BIGINT NOT NULL CHECK (expected_rows >= 0),
    rows_read                BIGINT NOT NULL DEFAULT 0 CHECK (rows_read >= 0),
    rows_bronze              BIGINT NOT NULL DEFAULT 0 CHECK (rows_bronze >= 0),
    rows_quarantined          BIGINT NOT NULL DEFAULT 0 CHECK (rows_quarantined >= 0),
    status                   TEXT NOT NULL DEFAULT 'discovered'
                             CHECK (status IN ('discovered','processing','loaded','failed')),
    attempt_count            INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    min_slot_ts              TIMESTAMPTZ,
    max_slot_ts              TIMESTAMPTZ,
    last_error               TEXT,
    discovered_at            TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    started_at               TIMESTAMPTZ,
    completed_at             TIMESTAMPTZ,
    silver_gold_processed_at TIMESTAMPTZ,
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT ck_ingestion_source_mode CHECK (
        (source_kind = 'backfill' AND stream_mode = 'historical')
        OR (source_kind = 'live' AND stream_mode IN ('simulation','realtime','quality_demo'))
    ),
    CONSTRAINT ck_ingestion_bounds CHECK (
        min_slot_ts IS NULL OR max_slot_ts IS NULL OR min_slot_ts <= max_slot_ts
    ),
    CONSTRAINT ck_ingestion_loaded_counts CHECK (
        status <> 'loaded' OR (
            completed_at IS NOT NULL AND
            rows_read = expected_rows AND
            rows_read = rows_bronze + rows_quarantined
        )
    ),
    CONSTRAINT ck_ingestion_processed CHECK (
        silver_gold_processed_at IS NULL OR status = 'loaded'
    )
);

-- 2. Bronze: parsed/type-standardized source rows with lineage.
-- Nullable business columns intentionally permit invalid business values
-- (e.g. missing service, failures > total) for Silver validation.
-- Unparseable values (e.g. a broken UUID) go directly to audit.quarantine.
CREATE TABLE IF NOT EXISTS bronze.application_metrics (
    bronze_id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_id           BIGINT NOT NULL REFERENCES audit.ingestion_log(file_id),
    source_row_number BIGINT NOT NULL CHECK (source_row_number >= 1),
    event_id          UUID,
    slot_date         DATE,
    slot_bucket_ts    TIMESTAMPTZ,
    timeslot_fmt      TEXT,
    interval_minutes  SMALLINT,
    service_name      TEXT,
    channel           TEXT,
    product           TEXT,
    process_name      TEXT,
    sub_process       TEXT,
    total_cases       INTEGER,
    failures          INTEGER,
    failure_rate_pct  NUMERIC,
    avg_trt_ms        NUMERIC,
    p95_trt_ms        NUMERIC,
    top_error_code    TEXT,
    ingested_at       TIMESTAMPTZ,
    telemetry         JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(telemetry) = 'object'),
    pipeline_loaded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_bronze_file_row UNIQUE (file_id, source_row_number)
);

-- 3. Silver: validated single current revision per application and slot.
-- In Stage 1 the four descriptive dimensions are fixed per service, so the
-- shorter unique key enforces the confirmed one-record-per-app-per-slot grain.
-- A future change to multiple dimensional rows requires an explicit migration.
CREATE TABLE IF NOT EXISTS silver.application_metrics (
    event_id          UUID PRIMARY KEY,
    slot_date         DATE NOT NULL,
    slot_bucket_ts    TIMESTAMPTZ NOT NULL,
    timeslot_fmt      TEXT NOT NULL,
    interval_minutes  SMALLINT NOT NULL DEFAULT 5 CHECK (interval_minutes = 5),
    service_name      TEXT NOT NULL CHECK (service_name IN (
        'kyc-wrapper','banking-wrapper','photo-match','URBAN Gen AI API_OCR','RURAL Gen AI API_OCR')),
    channel           TEXT NOT NULL CHECK (btrim(channel) <> ''),
    product           TEXT NOT NULL CHECK (btrim(product) <> ''),
    process_name      TEXT NOT NULL CHECK (btrim(process_name) <> ''),
    sub_process       TEXT NOT NULL CHECK (btrim(sub_process) <> ''),
    total_cases       INTEGER NOT NULL CHECK (total_cases >= 0),
    failures          INTEGER NOT NULL CHECK (failures >= 0 AND failures <= total_cases),
    failure_rate_pct  NUMERIC(7,4) GENERATED ALWAYS AS (
                          round(100.0 * failures / NULLIF(total_cases, 0), 4)
                      ) STORED,
    avg_trt_ms        NUMERIC(14,2),
    p95_trt_ms        NUMERIC(14,2),
    top_error_code    TEXT,
    ingested_at       TIMESTAMPTZ NOT NULL,
    telemetry         JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(telemetry) = 'object'),
    source_bronze_id  BIGINT NOT NULL UNIQUE REFERENCES bronze.application_metrics(bronze_id),
    silver_created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    silver_updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_silver_service_slot UNIQUE (service_name, slot_bucket_ts),
    CONSTRAINT ck_silver_slot_date CHECK (slot_date = (slot_bucket_ts AT TIME ZONE 'Asia/Kolkata')::date),
    CONSTRAINT ck_silver_slot_alignment CHECK (
        mod(extract(minute FROM (slot_bucket_ts AT TIME ZONE 'Asia/Kolkata'))::integer, 5) = 0
        AND extract(second FROM (slot_bucket_ts AT TIME ZONE 'Asia/Kolkata')) = 0
    ),
    CONSTRAINT ck_silver_display_time CHECK (
        timeslot_fmt = to_char(slot_bucket_ts AT TIME ZONE 'Asia/Kolkata', 'DD-YY, HH24:MI')
    ),
    CONSTRAINT ck_silver_source_arrival CHECK (ingested_at >= slot_bucket_ts + INTERVAL '5 minutes'),
    CONSTRAINT ck_silver_latency CHECK (
        (total_cases = 0 AND avg_trt_ms IS NULL AND p95_trt_ms IS NULL)
        OR (total_cases > 0 AND avg_trt_ms IS NOT NULL AND p95_trt_ms IS NOT NULL
            AND avg_trt_ms <> 'NaN'::numeric AND p95_trt_ms <> 'NaN'::numeric
            AND avg_trt_ms >= 0 AND p95_trt_ms >= avg_trt_ms)
    ),
    CONSTRAINT ck_silver_error_code CHECK (
        (failures = 0 AND top_error_code IS NULL)
        OR (failures > 0 AND top_error_code IS NOT NULL AND btrim(top_error_code) <> '')
    )
);

-- 4. Gold hourly aggregate: one row per application per IST hour.
-- max_slot_p95_trt_ms is a MAX of slot p95 values, NOT a global p95.
CREATE TABLE IF NOT EXISTS gold.hourly_kpi (
    service_name          TEXT NOT NULL,
    hour_bucket_ts         TIMESTAMPTZ NOT NULL,
    observed_slots         SMALLINT NOT NULL CHECK (observed_slots BETWEEN 1 AND 12),
    total_cases            BIGINT NOT NULL CHECK (total_cases >= 0),
    failures               BIGINT NOT NULL CHECK (failures >= 0 AND failures <= total_cases),
    failure_rate_pct       NUMERIC(7,4) GENERATED ALWAYS AS (
                               round(100.0 * failures / NULLIF(total_cases, 0), 4)
                           ) STORED,
    weighted_avg_trt_ms    NUMERIC(14,2),
    max_slot_p95_trt_ms    NUMERIC(14,2),
    refreshed_at           TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (service_name, hour_bucket_ts),
    CHECK (hour_bucket_ts AT TIME ZONE 'Asia/Kolkata' =
        date_trunc('hour', hour_bucket_ts AT TIME ZONE 'Asia/Kolkata')),
    CHECK (
        (total_cases = 0 AND weighted_avg_trt_ms IS NULL AND max_slot_p95_trt_ms IS NULL)
        OR (total_cases > 0 AND weighted_avg_trt_ms IS NOT NULL AND max_slot_p95_trt_ms IS NOT NULL
            AND weighted_avg_trt_ms <> 'NaN'::numeric AND max_slot_p95_trt_ms <> 'NaN'::numeric
            AND weighted_avg_trt_ms >= 0 AND max_slot_p95_trt_ms >= weighted_avg_trt_ms)
    )
);

-- 5. Gold daily aggregate: one row per application per IST date.
CREATE TABLE IF NOT EXISTS gold.daily_kpi (
    service_name          TEXT NOT NULL,
    slot_date              DATE NOT NULL,
    observed_slots         SMALLINT NOT NULL CHECK (observed_slots BETWEEN 1 AND 288),
    total_cases            BIGINT NOT NULL CHECK (total_cases >= 0),
    failures               BIGINT NOT NULL CHECK (failures >= 0 AND failures <= total_cases),
    failure_rate_pct       NUMERIC(7,4) GENERATED ALWAYS AS (
                               round(100.0 * failures / NULLIF(total_cases, 0), 4)
                           ) STORED,
    weighted_avg_trt_ms    NUMERIC(14,2),
    max_slot_p95_trt_ms    NUMERIC(14,2),
    refreshed_at           TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (service_name, slot_date),
    CHECK (
        (total_cases = 0 AND weighted_avg_trt_ms IS NULL AND max_slot_p95_trt_ms IS NULL)
        OR (total_cases > 0 AND weighted_avg_trt_ms IS NOT NULL AND max_slot_p95_trt_ms IS NOT NULL
            AND weighted_avg_trt_ms <> 'NaN'::numeric AND max_slot_p95_trt_ms <> 'NaN'::numeric
            AND weighted_avg_trt_ms >= 0 AND max_slot_p95_trt_ms >= weighted_avg_trt_ms)
    )
);

-- 6. Gold latest application snapshot, one row per application.
-- Status threshold policy is defined in the transformation stage, not guessed.
CREATE TABLE IF NOT EXISTS gold.application_health (
    service_name    TEXT PRIMARY KEY,
    latest_slot_ts  TIMESTAMPTZ NOT NULL,
    total_cases     INTEGER NOT NULL CHECK (total_cases >= 0),
    failures        INTEGER NOT NULL CHECK (failures >= 0 AND failures <= total_cases),
    failure_rate_pct NUMERIC(7,4) GENERATED ALWAYS AS (
                          round(100.0 * failures / NULLIF(total_cases, 0), 4)
                      ) STORED,
    avg_trt_ms      NUMERIC(14,2),
    p95_trt_ms      NUMERIC(14,2),
    health_status   TEXT NOT NULL DEFAULT 'UNKNOWN'
                    CHECK (health_status IN ('HEALTHY','WARNING','CRITICAL','NO_TRAFFIC','UNKNOWN')),
    status_reason   TEXT,
    refreshed_at    TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT fk_health_silver_slot FOREIGN KEY (service_name, latest_slot_ts)
        REFERENCES silver.application_metrics(service_name, slot_bucket_ts),
    CHECK (
        (total_cases = 0 AND avg_trt_ms IS NULL AND p95_trt_ms IS NULL)
        OR (total_cases > 0 AND avg_trt_ms IS NOT NULL AND p95_trt_ms IS NOT NULL
            AND avg_trt_ms <> 'NaN'::numeric AND p95_trt_ms <> 'NaN'::numeric
            AND avg_trt_ms >= 0 AND p95_trt_ms >= avg_trt_ms)
    )
);

-- 7. Audit progress and event-time watermark.
-- Informational progress/horizon; never use last_event_ts as a hard reject
-- condition for new files or late records.
CREATE TABLE IF NOT EXISTS audit.pipeline_watermark (
    pipeline_name   TEXT NOT NULL,
    stream_key      TEXT NOT NULL,
    last_event_ts   TIMESTAMPTZ,
    last_bronze_id  BIGINT CHECK (last_bronze_id >= 0),
    overlap_minutes INTEGER NOT NULL DEFAULT 60 CHECK (overlap_minutes >= 0),
    last_success_at TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (pipeline_name, stream_key)
);

-- 8. Audit rejected rows. File-level failures belong to ingestion_log.
-- One rejection per source row per stage, possibly multiple reason codes.
CREATE TABLE IF NOT EXISTS audit.quarantine (
    quarantine_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_id           BIGINT NOT NULL REFERENCES audit.ingestion_log(file_id),
    source_row_number BIGINT NOT NULL CHECK (source_row_number >= 1),
    bronze_id         BIGINT REFERENCES bronze.application_metrics(bronze_id),
    rejected_stage    TEXT NOT NULL CHECK (rejected_stage IN ('ingestion','silver')),
    reason_codes      TEXT[] NOT NULL CHECK (cardinality(reason_codes) > 0),
    error_detail      TEXT,
    raw_record        JSONB NOT NULL,
    rejected_at       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_quarantine_source_stage UNIQUE (file_id, source_row_number, rejected_stage),
    CONSTRAINT ck_quarantine_stage_lineage CHECK (
        (rejected_stage = 'ingestion' AND bronze_id IS NULL)
        OR (rejected_stage = 'silver' AND bronze_id IS NOT NULL)
    )
);

-- Carefully chosen indexes for the actual query/processing patterns.
-- Primary and unique constraints already create their own indexes.
CREATE INDEX IF NOT EXISTS ix_ingestion_pending
    ON audit.ingestion_log (status, file_id);
CREATE INDEX IF NOT EXISTS ix_ingestion_transform_pending
    ON audit.ingestion_log (file_id)
    WHERE status = 'loaded' AND silver_gold_processed_at IS NULL;
CREATE INDEX IF NOT EXISTS ix_bronze_event_id
    ON bronze.application_metrics (event_id);
CREATE INDEX IF NOT EXISTS ix_bronze_slot
    ON bronze.application_metrics (slot_bucket_ts);
CREATE INDEX IF NOT EXISTS ix_bronze_loaded
    ON bronze.application_metrics (pipeline_loaded_at, bronze_id);
CREATE INDEX IF NOT EXISTS ix_silver_slot
    ON silver.application_metrics (slot_bucket_ts);
CREATE INDEX IF NOT EXISTS ix_silver_date
    ON silver.application_metrics (slot_date, service_name);
CREATE INDEX IF NOT EXISTS ix_gold_hour
    ON gold.hourly_kpi (hour_bucket_ts);
CREATE INDEX IF NOT EXISTS ix_gold_date
    ON gold.daily_kpi (slot_date);
CREATE INDEX IF NOT EXISTS ix_quarantine_bronze
    ON audit.quarantine (bronze_id);

COMMIT;
