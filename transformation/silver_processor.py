"""Per-file transactional Silver transform: Python quality rules + set-based SQL."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from generation.generators.backfill_generator import SERVICES
from .silver_rules import CANDIDATE_COLUMNS, validate_and_clean, json_record

SQL_DIR = Path(__file__).resolve().parent / "sql"
LOCK_ID = 2031120301
CHUNK = 4096
HISTORICAL_PATHS = ["data/" + cfg[0] for cfg in SERVICES.values()]


@dataclass
class Stats:
    inserted: int
    updated: int
    skipped: int
    quarantined: int
    repaired: int
    late_inserts: int

    @property
    def rows(self):
        return self.inserted + self.updated + self.skipped + self.quarantined


def sql_file(name):
    return (SQL_DIR / name).read_text(encoding="utf-8")


def verify_and_lock(conn):
    if conn.execute("SELECT current_database()").fetchone()[0] != "vision-ai":
        raise RuntimeError("Expected database vision-ai")
    needed = conn.execute("""
        SELECT count(*) FROM information_schema.columns
        WHERE table_schema='audit' AND table_name='ingestion_log'
          AND column_name IN ('silver_processed_at','silver_attempt_count','silver_last_error',
            'silver_rows_inserted','silver_rows_updated','silver_rows_skipped',
            'silver_rows_quarantined','silver_rows_repaired','silver_late_inserts')
    """).fetchone()[0]
    if needed != 9:
        raise RuntimeError("Run transformation/sql/01_silver_checkpoint.sql first")
    if not conn.execute("SELECT pg_try_advisory_lock(%s::bigint)", (LOCK_ID,)).fetchone()[0]:
        raise RuntimeError("Another cooperating transformation worker is active")


def historical_complete(conn):
    count = conn.execute("""
        SELECT count(*) FROM audit.ingestion_log
        WHERE source_path=ANY(%s) AND source_kind='backfill' AND stream_mode='historical'
          AND status='loaded' AND silver_processed_at IS NOT NULL
    """, (HISTORICAL_PATHS,)).fetchone()[0]
    return count == len(HISTORICAL_PATHS)


def pending_files(conn, source="all"):
    # Canonical input only. QA smoke files are processed directly in rollback test.
    return conn.execute("""
        SELECT file_id, source_path, source_kind
        FROM audit.ingestion_log
        WHERE status='loaded' AND silver_processed_at IS NULL
          AND (
              (%s IN ('backfill','all') AND source_kind='backfill'
               AND stream_mode='historical' AND source_path=ANY(%s))
              OR
              (%s IN ('live','all') AND source_kind='live' AND stream_mode='simulation'
               AND source_path LIKE 'data/live/simulation/slot_%%/%%')
          )
        ORDER BY CASE source_kind WHEN 'backfill' THEN 0 ELSE 1 END, file_id
    """, (source, HISTORICAL_PATHS, source)).fetchall()


def copy_valid_and_invalid(conn, file_id, manifest_service):
    """Use indexed keyset pagination and bounded COPY chunks."""
    from psycopg.rows import dict_row
    from psycopg.types.json import Jsonb

    last_row, read, validation_rejects, max_id = 0, 0, 0, None
    copy_candidates = "COPY pg_temp.silver_candidates (" + ",".join(CANDIDATE_COLUMNS) + ") FROM STDIN"
    while True:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute("""
                SELECT * FROM bronze.application_metrics
                WHERE file_id=%s AND source_row_number>%s
                ORDER BY source_row_number LIMIT %s
            """, (file_id, last_row, CHUNK))
            rows = cur.fetchall()
        if not rows:
            break
        last_row = rows[-1]["source_row_number"]
        accepted, rejected = [], []
        for row in rows:
            read += 1
            max_id = max(max_id or 0, row["bronze_id"])
            decision = validate_and_clean(row, manifest_service)
            if decision.record is None:
                validation_rejects += 1
                rejected.append((file_id,row["source_row_number"],row["bronze_id"],"silver",
                                 decision.reasons,"Silver validation failed",Jsonb(json_record(row))))
            else:
                candidate = decision.record
                accepted.append(tuple(Jsonb(candidate[k]) if k == "telemetry" else candidate[k]
                                      for k in CANDIDATE_COLUMNS))
        with conn.cursor() as cur:
            if accepted:
                with cur.copy(copy_candidates) as copy:
                    for row in accepted:
                        copy.write_row(row)
            if rejected:
                with cur.copy("""
                    COPY audit.quarantine(file_id,source_row_number,bronze_id,rejected_stage,
                        reason_codes,error_detail,raw_record) FROM STDIN
                """) as copy:
                    for row in rejected:
                        copy.write_row(row)
    return read, validation_rejects, max_id


def transform_file(conn, file_id: int) -> Stats | None:
    """A file is committed as a unit; on failure it remains pending."""
    # Separate attempt transaction persists even if the data transaction fails.
    with conn.transaction():
        ledger = conn.execute("""
            SELECT status, silver_processed_at FROM audit.ingestion_log
            WHERE file_id=%s FOR UPDATE
        """, (file_id,)).fetchone()
        if ledger is None or ledger[0] != "loaded":
            raise ValueError("Only committed Bronze files may transform")
        if ledger[1] is not None:
            return None
        conn.execute("""
            UPDATE audit.ingestion_log SET silver_attempt_count=silver_attempt_count+1,
                silver_last_error=NULL,updated_at=clock_timestamp() WHERE file_id=%s
        """, (file_id,))
    try:
        with conn.transaction():
            manifest_service, expected = conn.execute("""
                SELECT service_name,rows_bronze
                FROM audit.ingestion_log WHERE file_id=%s AND status='loaded'
                  AND silver_processed_at IS NULL FOR UPDATE
            """, (file_id,)).fetchone()
            conn.execute(sql_file("02_create_candidates.sql"))
            read, validation_rejects, max_id = copy_valid_and_invalid(conn,file_id,manifest_service)
            if read != expected:
                raise ValueError(f"Bronze reconciliation failed: ledger={expected}, read={read}")
            conn.execute("ANALYZE pg_temp.silver_candidates")
            conn.execute(sql_file("03_classify_candidates.sql"))

            inserted, updated, skipped, conflicts, repaired, late, newest = conn.execute("""
                SELECT count(*) FILTER (WHERE outcome='insert'),
                       count(*) FILTER (WHERE outcome='update'),
                       count(*) FILTER (WHERE outcome='skip'),
                       count(*) FILTER (WHERE outcome='quarantine'),
                       count(*) FILTER (WHERE repaired AND outcome<>'quarantine'),
                       count(*) FILTER (WHERE late_insert),
                       max(slot_bucket_ts) FILTER (WHERE outcome<>'quarantine')
                FROM pg_temp.silver_decisions
            """).fetchone()
            stats = Stats(inserted,updated,skipped,validation_rejects+conflicts,repaired,late)
            if stats.rows != read:
                raise ValueError(f"Silver classification reconciliation failed: {stats.rows} vs {read}")

            written_conflicts = conn.execute("""
                INSERT INTO audit.quarantine (
                    file_id,source_row_number,bronze_id,rejected_stage,reason_codes,error_detail,raw_record
                )
                SELECT b.file_id,b.source_row_number,b.bronze_id,'silver',
                       ARRAY[d.reject_reason], 'Ambiguous revision or identity conflict',to_jsonb(b)
                FROM pg_temp.silver_decisions d
                JOIN bronze.application_metrics b ON b.bronze_id=d.source_bronze_id
                WHERE d.outcome='quarantine'
            """).rowcount
            if written_conflicts != conflicts:
                raise ValueError("Conflict quarantine count mismatch")

            changed = conn.execute(sql_file("04_upsert_silver.sql")).rowcount
            if changed != stats.inserted + stats.updated:
                raise ValueError("Actual upsert count differs from classified changes; rolled back")
            actual_q = conn.execute("""
                SELECT count(*) FROM audit.quarantine
                WHERE file_id=%s AND rejected_stage='silver'
            """, (file_id,)).fetchone()[0]
            if actual_q != stats.quarantined:
                raise ValueError("Actual Silver quarantine count mismatch")

            # Informational watermark, never a discovery filter. MAX is monotonic.
            conn.execute("""
                INSERT INTO audit.pipeline_watermark AS target
                    (pipeline_name,stream_key,last_event_ts,last_bronze_id,last_success_at)
                VALUES ('bronze_to_silver',%s,%s,%s,clock_timestamp())
                ON CONFLICT (pipeline_name,stream_key) DO UPDATE SET
                    last_event_ts=GREATEST(target.last_event_ts,EXCLUDED.last_event_ts),
                    last_bronze_id=GREATEST(target.last_bronze_id,EXCLUDED.last_bronze_id),
                    last_success_at=clock_timestamp(),updated_at=clock_timestamp()
            """, (manifest_service,newest,max_id))
            marked = conn.execute("""
                UPDATE audit.ingestion_log SET silver_processed_at=clock_timestamp(),
                    silver_rows_inserted=%s,silver_rows_updated=%s,silver_rows_skipped=%s,
                    silver_rows_quarantined=%s,silver_rows_repaired=%s,silver_late_inserts=%s,
                    silver_last_error=NULL,updated_at=clock_timestamp()
                WHERE file_id=%s AND silver_processed_at IS NULL
            """, (stats.inserted,stats.updated,stats.skipped,stats.quarantined,
                  stats.repaired,stats.late_inserts,file_id)).rowcount
            if marked != 1:
                raise ValueError("Silver checkpoint was not committed")
            # Explicit cleanup also allows several calls inside rollback-only QA transaction.
            conn.execute("DROP TABLE pg_temp.silver_decisions, pg_temp.silver_candidates")
            return stats
    except Exception as exc:
        try:
            with conn.transaction():
                conn.execute("""
                    UPDATE audit.ingestion_log SET silver_last_error=%s,updated_at=clock_timestamp()
                    WHERE file_id=%s AND silver_processed_at IS NULL
                """, (f"{type(exc).__name__}: {str(exc)[:1800]}",file_id))
        except Exception:
            print("Could not record failure; uncommitted file remains pending.",flush=True)
        raise
