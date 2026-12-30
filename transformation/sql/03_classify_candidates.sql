-- Inputs: pg_temp.silver_candidates, existing Silver, prior committed watermark.
-- Quarantine ambiguous ties; rank only eligible versions.
CREATE TEMP TABLE silver_decisions ON COMMIT DROP AS
WITH enriched AS (
    SELECT c.*,
           jsonb_build_array(c.total_cases,c.failures,c.avg_trt_ms,c.p95_trt_ms,
                             c.top_error_code,c.telemetry) AS payload,
           s.event_id AS existing_id,
           s.ingested_at AS existing_arrival,
           jsonb_build_array(s.total_cases,s.failures,s.avg_trt_ms,s.p95_trt_ms,
                             s.top_error_code,s.telemetry) AS existing_payload,
           (
               (s.event_id IS NOT NULL AND
                ROW(c.service_name,c.slot_bucket_ts,c.channel,c.product,c.process_name,c.sub_process)
                IS DISTINCT FROM
                ROW(s.service_name,s.slot_bucket_ts,s.channel,s.product,s.process_name,s.sub_process))
               OR (k.event_id IS NOT NULL AND k.event_id <> c.event_id)
           ) AS identity_conflict
    FROM pg_temp.silver_candidates c
    LEFT JOIN silver.application_metrics s ON s.event_id=c.event_id
    LEFT JOIN silver.application_metrics k
        ON k.service_name=c.service_name AND k.slot_bucket_ts=c.slot_bucket_ts
), conflicting_ties AS (
    SELECT event_id, ingested_at
    FROM enriched
    GROUP BY event_id, ingested_at
    HAVING count(DISTINCT payload) > 1
), checked AS (
    SELECT e.*,
        CASE
            WHEN e.identity_conflict THEN 'SILVER_IDENTITY_CONFLICT'
            WHEN t.event_id IS NOT NULL THEN 'CONFLICTING_SAME_ARRIVAL'
            WHEN e.existing_id IS NOT NULL AND e.existing_arrival=e.ingested_at
                 AND e.existing_payload IS DISTINCT FROM e.payload
                THEN 'CONFLICTING_SAME_ARRIVAL'
            ELSE NULL
        END AS reject_reason
    FROM enriched e
    LEFT JOIN conflicting_ties t USING(event_id,ingested_at)
), ranked AS (
    SELECT source_bronze_id,
           row_number() OVER (
               PARTITION BY event_id ORDER BY ingested_at DESC, source_bronze_id ASC
           ) AS candidate_rank
    FROM checked WHERE reject_reason IS NULL
), outcomes AS (
    SELECT c.source_bronze_id,c.source_row_number,c.event_id,c.service_name,c.slot_bucket_ts,
           c.repaired,c.reject_reason,
           CASE
               WHEN c.reject_reason IS NOT NULL THEN 'quarantine'
               WHEN r.candidate_rank > 1 THEN 'skip'
               WHEN c.existing_id IS NULL THEN 'insert'
               WHEN c.ingested_at > c.existing_arrival THEN 'update'
               ELSE 'skip'
           END AS outcome
    FROM checked c
    LEFT JOIN ranked r USING(source_bronze_id)
)
SELECT o.*,
       (o.outcome='insert' AND w.last_event_ts IS NOT NULL AND o.slot_bucket_ts < w.last_event_ts)
          AS late_insert
FROM outcomes o
LEFT JOIN audit.pipeline_watermark w
    ON w.pipeline_name='bronze_to_silver' AND w.stream_key=o.service_name;
