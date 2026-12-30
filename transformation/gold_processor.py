"""Transactional, ledger-driven Silver to Gold aggregation."""
from __future__ import annotations
from dataclasses import dataclass
from .silver_processor import HISTORICAL_PATHS, sql_file

LOCK_ID = 2031120302


@dataclass(frozen=True)
class GoldStats:
    files: int
    hours: int
    days: int
    health: int


def verify_and_lock(conn):
    if conn.execute("SELECT current_database()").fetchone()[0] != "vision-ai":
        raise RuntimeError("Expected database vision-ai")
    needed = conn.execute("""
        SELECT count(*) FROM information_schema.columns
        WHERE table_schema='audit' AND table_name='ingestion_log'
          AND column_name IN ('silver_processed_at','silver_gold_processed_at',
             'gold_attempt_count','gold_last_attempt_at','gold_last_error')
    """).fetchone()[0]
    if needed != 5 or conn.execute("SELECT to_regclass('gold.v_application_health')").fetchone()[0] is None:
        raise RuntimeError("Run Stage 3.1 then transformation/sql/06_gold_setup.sql")
    if not conn.execute("SELECT pg_try_advisory_lock(%s::bigint)",(LOCK_ID,)).fetchone()[0]:
        raise RuntimeError("Another Gold worker is active")


def historical_complete(conn):
    return conn.execute("""
        SELECT count(DISTINCT source_path) FROM audit.ingestion_log
        WHERE source_kind='backfill' AND stream_mode='historical'
          AND source_path=ANY(%s) AND status='loaded'
          AND silver_processed_at IS NOT NULL AND silver_gold_processed_at IS NOT NULL
    """,(HISTORICAL_PATHS,)).fetchone()[0] == len(HISTORICAL_PATHS)


def pending_files(conn,source,limit):
    return conn.execute("""
        SELECT file_id,source_path FROM audit.ingestion_log
        WHERE status='loaded' AND silver_processed_at IS NOT NULL
          AND silver_gold_processed_at IS NULL
          AND (
            (%s='backfill' AND source_kind='backfill' AND stream_mode='historical'
              AND source_path=ANY(%s))
            OR
            (%s='live' AND source_kind='live' AND stream_mode='simulation'
              AND source_path LIKE 'data/live/simulation/slot_%%/%%')
          )
        ORDER BY file_id LIMIT %s
    """,(source,HISTORICAL_PATHS,source,limit)).fetchall()


def refresh_health(conn,policies):
    conn.execute("""
        CREATE TEMP TABLE gold_health_policy (
            service_name text PRIMARY KEY, policy_version text,
            warning_count integer, warning_rate numeric,
            critical_count integer, critical_rate numeric
        ) ON COMMIT DROP
    """)
    with conn.cursor() as cur:
        with cur.copy("COPY pg_temp.gold_health_policy FROM STDIN") as copy:
            for p in policies.values():
                copy.write_row((p.service_name,p.version,p.warning_count,p.warning_rate,
                                p.critical_count,p.critical_rate))
    count=conn.execute(sql_file("10_refresh_health.sql")).rowcount
    conn.execute("DROP TABLE pg_temp.gold_health_policy")
    return count


def refresh_selected(conn,ids,policies):
    """Core refresh; caller must supply a transaction and Gold worker lock."""
    if not ids or len(set(ids))!=len(ids):
        raise ValueError("Expected unique, nonempty file IDs")
    conn.execute("""
        CREATE TEMP TABLE gold_pending_files (file_id bigint PRIMARY KEY) ON COMMIT DROP
    """)
    conn.execute("INSERT INTO pg_temp.gold_pending_files SELECT unnest(%s::bigint[])",(ids,))
    eligible=conn.execute("""
        SELECT count(*) FROM audit.ingestion_log a JOIN pg_temp.gold_pending_files p USING(file_id)
        WHERE a.status='loaded' AND a.silver_processed_at IS NOT NULL
          AND a.silver_gold_processed_at IS NULL
    """).fetchone()[0]
    if eligible!=len(ids):
        raise ValueError("Selection includes ineligible or already processed files")
    conn.execute(sql_file("07_gold_dirty_groups.sql"))
    conn.execute("""
        CREATE TEMP TABLE gold_dirty_hours ON COMMIT DROP AS
        SELECT DISTINCT service_name,
            date_trunc('hour',slot_bucket_ts AT TIME ZONE 'Asia/Kolkata')
                AT TIME ZONE 'Asia/Kolkata' AS hour_bucket_ts
        FROM pg_temp.gold_dirty_slots
    """)
    conn.execute("""
        CREATE TEMP TABLE gold_dirty_days ON COMMIT DROP AS
        SELECT DISTINCT service_name,slot_date FROM pg_temp.gold_dirty_slots
    """)
    conn.execute("ANALYZE pg_temp.gold_dirty_hours")
    conn.execute("ANALYZE pg_temp.gold_dirty_days")
    hours=conn.execute(sql_file("08_refresh_hourly.sql")).rowcount
    days=conn.execute(sql_file("09_refresh_daily.sql")).rowcount
    expected=conn.execute("""
        SELECT (SELECT count(*) FROM pg_temp.gold_dirty_hours),
               (SELECT count(*) FROM pg_temp.gold_dirty_days)
    """).fetchone()
    if (hours,days)!=expected:
        raise ValueError("Gold aggregate reconciliation failed")
    health=refresh_health(conn,policies)
    conn.execute("""
        INSERT INTO audit.pipeline_watermark AS target
            (pipeline_name,stream_key,last_event_ts,last_bronze_id,last_success_at)
        SELECT 'silver_to_gold',service_name,max(slot_bucket_ts),max(source_bronze_id),clock_timestamp()
        FROM pg_temp.gold_dirty_slots GROUP BY service_name
        ON CONFLICT(pipeline_name,stream_key) DO UPDATE SET
            last_event_ts=GREATEST(target.last_event_ts,EXCLUDED.last_event_ts),
            last_bronze_id=GREATEST(target.last_bronze_id,EXCLUDED.last_bronze_id),
            last_success_at=clock_timestamp(),updated_at=clock_timestamp()
    """)
    marked=conn.execute("""
        UPDATE audit.ingestion_log a SET silver_gold_processed_at=clock_timestamp(),
            gold_last_error=NULL,updated_at=clock_timestamp()
        FROM pg_temp.gold_pending_files p
        WHERE a.file_id=p.file_id AND a.silver_gold_processed_at IS NULL
    """).rowcount
    if marked!=len(ids):
        raise ValueError("Gold checkpoint count mismatch")
    conn.execute("""
        DROP TABLE pg_temp.gold_dirty_days,pg_temp.gold_dirty_hours,
                   pg_temp.gold_dirty_slots,pg_temp.gold_pending_files
    """)
    return GoldStats(marked,hours,days,health)


def process_batch(conn,ids,policies):
    """Commit checkpoint and published aggregates atomically; retry on failure."""
    with conn.transaction():
        marked=conn.execute("""
            UPDATE audit.ingestion_log SET gold_attempt_count=gold_attempt_count+1,
                gold_last_attempt_at=clock_timestamp(),updated_at=clock_timestamp(),gold_last_error=NULL
            WHERE file_id=ANY(%s) AND status='loaded' AND silver_processed_at IS NOT NULL
              AND silver_gold_processed_at IS NULL
        """,(ids,)).rowcount
        if marked!=len(ids):
            raise ValueError("Pending selection changed")
    try:
        with conn.transaction():
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            return refresh_selected(conn,ids,policies)
    except Exception as exc:
        try:
            with conn.transaction():
                conn.execute("""
                    UPDATE audit.ingestion_log SET gold_last_error=%s,updated_at=clock_timestamp()
                    WHERE file_id=ANY(%s) AND silver_gold_processed_at IS NULL
                """,(f"{type(exc).__name__}: {str(exc)[:1800]}",ids))
        except Exception:
            print("Could not write Gold error; uncommitted files remain pending.",flush=True)
        raise


def process_health_only(conn,policies):
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        return refresh_health(conn,policies)
