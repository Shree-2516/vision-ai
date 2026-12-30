-- Read-only verification: run in Query Tool on vision-ai after 01.
SET TIME ZONE 'Asia/Kolkata';

SELECT current_database() AS database_name, current_user AS database_user,
       current_setting('TimeZone') AS session_timezone;

-- Expect these 4 project schemas (public and PostgreSQL system schemas are excluded).
SELECT schema_name
FROM information_schema.schemata
WHERE schema_name IN ('audit','bronze','silver','gold')
ORDER BY schema_name;

-- Expect exactly these 8 base tables on a newly initialized project.
SELECT table_schema, table_name
FROM information_schema.tables
WHERE table_schema IN ('audit','bronze','silver','gold')
  AND table_type = 'BASE TABLE'
ORDER BY table_schema, table_name;

-- All field definitions, including stored generated columns.
SELECT table_schema, table_name, ordinal_position, column_name, data_type,
       is_nullable, is_generated, generation_expression
FROM information_schema.columns
WHERE table_schema IN ('audit','bronze','silver','gold')
ORDER BY table_schema, table_name, ordinal_position;

-- Constraints including primary/foreign/unique/check.
SELECT n.nspname AS schema_name, t.relname AS table_name,
       c.conname AS constraint_name, pg_get_constraintdef(c.oid) AS definition
FROM pg_constraint c
JOIN pg_class t ON t.oid = c.conrelid
JOIN pg_namespace n ON n.oid = t.relnamespace
WHERE n.nspname IN ('audit','bronze','silver','gold')
ORDER BY schema_name, table_name, constraint_name;

-- Inspect physical indexes.
SELECT schemaname, tablename, indexname, indexdef
FROM pg_indexes
WHERE schemaname IN ('audit','bronze','silver','gold')
ORDER BY schemaname, tablename, indexname;

-- Initially all 8 row counts are zero. Later the same query shows progress.
SELECT 'audit.ingestion_log' AS table_name, count(*) AS row_count FROM audit.ingestion_log
UNION ALL SELECT 'audit.pipeline_watermark', count(*) FROM audit.pipeline_watermark
UNION ALL SELECT 'audit.quarantine', count(*) FROM audit.quarantine
UNION ALL SELECT 'bronze.application_metrics', count(*) FROM bronze.application_metrics
UNION ALL SELECT 'silver.application_metrics', count(*) FROM silver.application_metrics
UNION ALL SELECT 'gold.hourly_kpi', count(*) FROM gold.hourly_kpi
UNION ALL SELECT 'gold.daily_kpi', count(*) FROM gold.daily_kpi
UNION ALL SELECT 'gold.application_health', count(*) FROM gold.application_health;
