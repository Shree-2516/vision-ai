-- Recompute from current Silver, never sum only incoming changes.
-- Conservative: any touched event with a current Silver row flags its group,
-- even if this particular Bronze version was stale/invalid.
CREATE TEMP TABLE gold_dirty_slots ON COMMIT DROP AS
SELECT DISTINCT s.service_name,s.slot_bucket_ts,s.slot_date,s.source_bronze_id
FROM pg_temp.gold_pending_files p
JOIN bronze.application_metrics b ON b.file_id=p.file_id
JOIN silver.application_metrics s ON s.event_id=b.event_id;
