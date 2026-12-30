INSERT INTO gold.daily_kpi AS target (
    service_name,slot_date,observed_slots,total_cases,failures,
    weighted_avg_trt_ms,max_slot_p95_trt_ms
)
SELECT d.service_name,d.slot_date,count(*)::smallint,
       sum(s.total_cases),sum(s.failures),
       round(sum(s.avg_trt_ms*s.total_cases)/NULLIF(sum(s.total_cases),0),2),
       max(s.p95_trt_ms)
FROM pg_temp.gold_dirty_days d
JOIN silver.application_metrics s ON s.service_name=d.service_name AND s.slot_date=d.slot_date
GROUP BY d.service_name,d.slot_date
ON CONFLICT(service_name,slot_date) DO UPDATE SET
    observed_slots=EXCLUDED.observed_slots,total_cases=EXCLUDED.total_cases,
    failures=EXCLUDED.failures,weighted_avg_trt_ms=EXCLUDED.weighted_avg_trt_ms,
    max_slot_p95_trt_ms=EXCLUDED.max_slot_p95_trt_ms,refreshed_at=clock_timestamp();
