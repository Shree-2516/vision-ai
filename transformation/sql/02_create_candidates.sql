-- Transaction-local working table; no permanent ninth table.
CREATE TEMP TABLE silver_candidates (
    event_id UUID NOT NULL,
    slot_date DATE NOT NULL,
    slot_bucket_ts TIMESTAMPTZ NOT NULL,
    timeslot_fmt TEXT NOT NULL,
    interval_minutes SMALLINT NOT NULL,
    service_name TEXT NOT NULL,
    channel TEXT NOT NULL,
    product TEXT NOT NULL,
    process_name TEXT NOT NULL,
    sub_process TEXT NOT NULL,
    total_cases INTEGER NOT NULL,
    failures INTEGER NOT NULL,
    avg_trt_ms NUMERIC(14,2),
    p95_trt_ms NUMERIC(14,2),
    top_error_code TEXT,
    ingested_at TIMESTAMPTZ NOT NULL,
    telemetry JSONB NOT NULL,
    source_bronze_id BIGINT PRIMARY KEY,
    source_row_number BIGINT NOT NULL,
    repaired BOOLEAN NOT NULL
) ON COMMIT DROP;
