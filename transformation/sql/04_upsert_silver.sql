-- One eligible winning candidate per event. Do not insert the generated rate.
INSERT INTO silver.application_metrics AS target (
    event_id,slot_date,slot_bucket_ts,timeslot_fmt,interval_minutes,
    service_name,channel,product,process_name,sub_process,
    total_cases,failures,avg_trt_ms,p95_trt_ms,top_error_code,ingested_at,telemetry,source_bronze_id
)
SELECT c.event_id,c.slot_date,c.slot_bucket_ts,c.timeslot_fmt,c.interval_minutes,
       c.service_name,c.channel,c.product,c.process_name,c.sub_process,
       c.total_cases,c.failures,c.avg_trt_ms,c.p95_trt_ms,c.top_error_code,c.ingested_at,c.telemetry,c.source_bronze_id
FROM pg_temp.silver_candidates c
JOIN pg_temp.silver_decisions d USING(source_bronze_id)
WHERE d.outcome IN ('insert','update')
ON CONFLICT (event_id) DO UPDATE SET
    total_cases=EXCLUDED.total_cases,
    failures=EXCLUDED.failures,
    avg_trt_ms=EXCLUDED.avg_trt_ms,
    p95_trt_ms=EXCLUDED.p95_trt_ms,
    top_error_code=EXCLUDED.top_error_code,
    ingested_at=EXCLUDED.ingested_at,
    telemetry=EXCLUDED.telemetry,
    source_bronze_id=EXCLUDED.source_bronze_id,
    silver_updated_at=clock_timestamp()
WHERE EXCLUDED.ingested_at > target.ingested_at
  AND ROW(EXCLUDED.service_name,EXCLUDED.slot_bucket_ts,EXCLUDED.channel,EXCLUDED.product,
          EXCLUDED.process_name,EXCLUDED.sub_process)
      IS NOT DISTINCT FROM
      ROW(target.service_name,target.slot_bucket_ts,target.channel,target.product,
          target.process_name,target.sub_process);
