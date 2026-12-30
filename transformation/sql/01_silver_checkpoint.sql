-- Stage 3.1: additive migration; run the whole file in pgAdmin vision-ai.
-- No DROP, TRUNCATE, data reload or modification of raw/Bronze.
BEGIN;
DO $guard$
BEGIN
    IF current_database() <> 'vision-ai' THEN
        RAISE EXCEPTION 'Connect to vision-ai first';
    END IF;
END;
$guard$;

ALTER TABLE audit.ingestion_log
    ADD COLUMN IF NOT EXISTS silver_processed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS silver_attempt_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS silver_last_error TEXT,
    ADD COLUMN IF NOT EXISTS silver_rows_inserted BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS silver_rows_updated BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS silver_rows_skipped BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS silver_rows_quarantined BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS silver_rows_repaired BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS silver_late_inserts BIGINT NOT NULL DEFAULT 0;

DO $checks$
BEGIN
    IF EXISTS (
        SELECT 1 FROM audit.ingestion_log
        WHERE silver_gold_processed_at IS NOT NULL AND silver_processed_at IS NULL
    ) THEN
        RAISE EXCEPTION 'Existing Gold checkpoint without Silver checkpoint; review prior migration before continuing';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid='audit.ingestion_log'::regclass AND conname='ck_silver_file_progress'
    ) THEN
        ALTER TABLE audit.ingestion_log ADD CONSTRAINT ck_silver_file_progress CHECK (
            silver_attempt_count >= 0 AND
            silver_rows_inserted >= 0 AND silver_rows_updated >= 0
            AND silver_rows_skipped >= 0 AND silver_rows_quarantined >= 0
            AND silver_rows_repaired >= 0 AND silver_late_inserts >= 0
            AND (silver_processed_at IS NULL OR (
                status='loaded'
                AND rows_bronze = silver_rows_inserted + silver_rows_updated
                                 + silver_rows_skipped + silver_rows_quarantined
                AND silver_rows_repaired <= silver_rows_inserted + silver_rows_updated + silver_rows_skipped
                AND silver_late_inserts <= silver_rows_inserted
            ))
            AND (silver_gold_processed_at IS NULL OR silver_processed_at IS NOT NULL)
        );
    END IF;
END;
$checks$;

CREATE INDEX IF NOT EXISTS ix_ingestion_silver_pending
    ON audit.ingestion_log(file_id)
    WHERE status='loaded' AND silver_processed_at IS NULL;
CREATE INDEX IF NOT EXISTS ix_ingestion_gold_pending
    ON audit.ingestion_log(file_id)
    WHERE status='loaded' AND silver_processed_at IS NOT NULL AND silver_gold_processed_at IS NULL;
COMMIT;
