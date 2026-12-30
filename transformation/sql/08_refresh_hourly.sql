INSERT INTO gold.hourly_kpi AS target (
    service_name,hour_bucket_ts,observed_slots,total_cases,failures,
    weighted_avg_trt_ms,max_slot_p95_trt_ms
)
SELECT h.service_name,h.hour_bucket_ts,count(*)::smallint,
       sum(s.total_cases),sum(s.failures),
       round(sum(s.avg_trt_ms*s.total_cases)/NULLIF(sum(s.total_cases),0),2),
       max(s.p95_trt_ms)
FROM pg_temp.gold_dirty_hours h
JOIN silver.application_metrics s
    ON s.service_name=h.service_name AND s.slot_bucket_ts>=h.hour_bucket_ts
    AND s.slot_bucket_ts<h.hour_bucket_ts+INTERVAL '1 hour'
GROUP BY h.service_name,h.hour_bucket_ts
ON CONFLICT(service_name,hour_bucket_ts) DO UPDATE SET
    observed_slots=EXCLUDED.observed_slots,total_cases=EXCLUDED.total_cases,
    failures=EXCLUDED.failures,weighted_avg_trt_ms=EXCLUDED.weighted_avg_trt_ms,
    max_slot_p95_trt_ms=EXCLUDED.max_slot_p95_trt_ms,refreshed_at=clock_timestamp();
