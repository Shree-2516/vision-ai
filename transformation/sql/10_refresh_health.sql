-- Indexed latest-slot lookup for each of the five configured services.
WITH latest AS (
    SELECT s.*,p.policy_version,p.warning_count,p.warning_rate,p.critical_count,p.critical_rate
    FROM pg_temp.gold_health_policy p
    CROSS JOIN LATERAL (
        SELECT * FROM silver.application_metrics
        WHERE service_name=p.service_name
        ORDER BY slot_bucket_ts DESC LIMIT 1
    ) s
), classified AS (
    SELECT *,
        CASE WHEN total_cases=0 THEN 'NO_TRAFFIC'
             WHEN failures>=critical_count OR failure_rate_pct>=critical_rate THEN 'CRITICAL'
             WHEN failures>=warning_count OR failure_rate_pct>=warning_rate THEN 'WARNING'
             ELSE 'HEALTHY' END AS status
    FROM latest
)
INSERT INTO gold.application_health AS target (
    service_name,latest_slot_ts,total_cases,failures,avg_trt_ms,p95_trt_ms,health_status,status_reason
)
SELECT service_name,slot_bucket_ts,total_cases,failures,avg_trt_ms,p95_trt_ms,status,
       concat(
           CASE WHEN status='NO_TRAFFIC' THEN 'No requests in the latest slot'
                WHEN status='CRITICAL' THEN concat_ws('; ',
                    CASE WHEN failures>=critical_count THEN concat('Failure count ',failures,' >= ',critical_count) END,
                    CASE WHEN failure_rate_pct>=critical_rate THEN concat('Failure rate ',failure_rate_pct,'% >= ',critical_rate,'%') END)
                WHEN status='WARNING' THEN concat_ws('; ',
                    CASE WHEN failures>=warning_count THEN concat('Failure count ',failures,' >= ',warning_count) END,
                    CASE WHEN failure_rate_pct>=warning_rate THEN concat('Failure rate ',failure_rate_pct,'% >= ',warning_rate,'%') END)
                ELSE 'Both failure metrics below warning thresholds'
           END,
           ' | policy=',policy_version,
           ' | warning=',warning_count,' or ',warning_rate,'%; critical=',critical_count,' or ',critical_rate,'%'
       )
FROM classified
ON CONFLICT(service_name) DO UPDATE SET
    latest_slot_ts=EXCLUDED.latest_slot_ts,total_cases=EXCLUDED.total_cases,
    failures=EXCLUDED.failures,avg_trt_ms=EXCLUDED.avg_trt_ms,p95_trt_ms=EXCLUDED.p95_trt_ms,
    health_status=EXCLUDED.health_status,status_reason=EXCLUDED.status_reason,refreshed_at=clock_timestamp();
