"""Transactional PostgreSQL Bronze loading. psycopg is imported only for DB runs."""
from __future__ import annotations

from pathlib import Path
import json
import os
import uuid

import pyarrow.parquet as pq
from .discovery import SourceFile, verify_source
from .normalization import StageResult, stage_file
from generation.generators.backfill_generator import SHARED_COLUMNS

LOCK_ID = 2031120202
EXPECTED_DATABASE = "vision-ai"
BRONZE_COLUMNS = ["file_id", "source_row_number", *SHARED_COLUMNS, "telemetry"]


def connect(root: Path):
    from dotenv import load_dotenv
    import psycopg

    env = root / ".env"
    if not env.is_file():
        raise RuntimeError("Missing project .env: complete Stage 2.1 first.")
    load_dotenv(env, override=False, interpolate=False)
    names = ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD")
    missing = [name for name in names if not os.environ.get(name)]
    if missing:
        raise RuntimeError("Missing environment settings: " + ", ".join(missing))
    if os.environ["PGDATABASE"] != EXPECTED_DATABASE:
        raise RuntimeError("Refusing to connect to a database other than vision-ai")
    if os.environ["PGPASSWORD"] == "REPLACE_WITH_YOUR_LOCAL_PASSWORD":
        raise RuntimeError("Replace the placeholder password in your private .env")
    try:
        return psycopg.connect(
            host=os.environ["PGHOST"], port=int(os.environ["PGPORT"]),
            dbname=os.environ["PGDATABASE"], user=os.environ["PGUSER"],
            password=os.environ["PGPASSWORD"], connect_timeout=5,
            options="-c timezone=Asia/Kolkata", autocommit=True,
        )
    except (psycopg.Error, ValueError) as exc:
        raise RuntimeError(f"PostgreSQL connection failed ({type(exc).__name__}). Check .env and server.") from None


def verify_database(conn) -> None:
    found = conn.execute("SELECT current_database()").fetchone()[0]
    if found != EXPECTED_DATABASE:
        raise RuntimeError("Unexpected database")
    tables = conn.execute("""
        SELECT to_regclass('audit.ingestion_log'), to_regclass('bronze.application_metrics'),
               to_regclass('audit.quarantine'), to_regclass('audit.pipeline_watermark')
    """).fetchone()
    if any(table is None for table in tables):
        raise RuntimeError("Stage 2.1 schema is missing. Run 01_create_schema.sql first.")
    if not conn.execute("SELECT pg_try_advisory_lock(%s::bigint)", (LOCK_ID,)).fetchone()[0]:
        raise RuntimeError("Another Vision AI ingestion worker is running. Stop it first.")
    # Session advisory lock is released automatically when the connection closes.


def get_ledger(conn, source: SourceFile):
    return conn.execute("""
        SELECT file_id, file_sha256, source_format, source_kind, stream_mode,
               batch_id, service_name, file_size_bytes, expected_rows, status
        FROM audit.ingestion_log WHERE source_path = %s
    """, (source.source_path,)).fetchone()


def loaded_index(conn) -> dict:
    """One query per scan rather than one round trip for every completed file."""
    rows = conn.execute("""
        SELECT source_path, file_id, file_sha256, source_format, source_kind, stream_mode,
               batch_id, service_name, file_size_bytes, expected_rows, status
        FROM audit.ingestion_log WHERE status='loaded'
    """).fetchall()
    return {row[0]: row[1:] for row in rows}


def check_identity(source: SourceFile, row) -> None:
    if tuple(row[1:9]) != source.identity():
        raise ValueError(f"Source identity changed at immutable path {source.source_path}; existing ledger preserved")


def backfill_is_loaded(conn, sources: list[SourceFile]) -> bool:
    for source in sources:
        row = get_ledger(conn, source)
        if row is None or row[-1] != "loaded":
            return False
        check_identity(source, row)
    return True


def claim_file(conn, source: SourceFile) -> tuple[int, bool]:
    """Register path, check immutable identity, then mark processing in a transaction."""
    with conn.transaction():
        conn.execute("""
            INSERT INTO audit.ingestion_log (
                source_path, file_sha256, source_format, source_kind, stream_mode,
                batch_id, service_name, file_size_bytes, expected_rows
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (source_path) DO NOTHING
        """, (source.source_path, *source.identity()))
        row = get_ledger(conn, source)
        check_identity(source, row)
        file_id, status = row[0], row[-1]
        if status == "loaded":
            return file_id, False
        conn.execute("""
            UPDATE audit.ingestion_log SET status='processing', attempt_count=attempt_count+1,
                started_at=clock_timestamp(), updated_at=clock_timestamp(),
                completed_at=NULL, last_error=NULL,
                rows_read=0, rows_bronze=0, rows_quarantined=0
            WHERE file_id=%s
        """, (file_id,))
        return file_id, True


def mark_failed(conn, file_id: int, error: Exception) -> None:
    with conn.transaction():
        # Do not modify a successfully committed file if the connection failed
        # at the moment of acknowledging COMMIT.
        conn.execute("""
            UPDATE audit.ingestion_log SET status='failed', last_error=%s,
                completed_at=clock_timestamp(), updated_at=clock_timestamp()
            WHERE file_id=%s AND status='processing'
        """, (f"{type(error).__name__}: {str(error)[:1800]}", file_id))


def bronze_tuple(record: dict, file_id: int, jsonb):
    values = []
    for name in SHARED_COLUMNS:
        value = record[name]
        if name == "event_id" and value is not None:
            value = uuid.UUID(value)
        values.append(value)
    return (file_id, record["source_row_number"], *values,
            jsonb(json.loads(record["telemetry_json"])))


def load_staged(conn, root: Path, source: SourceFile, file_id: int, staged: StageResult) -> None:
    """COPY accepted and rejected rows and commit ledger+watermark together."""
    from psycopg.types.json import Jsonb

    # Identifier list is fixed in our source contract. Parameters are used for values.
    sql = "COPY bronze.application_metrics (" + ",".join(BRONZE_COLUMNS) + ") FROM STDIN"
    inserted = quarantined = 0
    with conn.transaction():
        with conn.cursor() as cursor:
            with cursor.copy(sql) as copy:
                for batch in pq.ParquetFile(staged.parquet).iter_batches(batch_size=4096):
                    for row in batch.to_pylist():
                        if row["source_path"] != source.source_path:
                            raise ValueError("Staging lineage mismatch")
                        copy.write_row(bronze_tuple(row, file_id, Jsonb))
                        inserted += 1
            with cursor.copy("""
                COPY audit.quarantine (
                    file_id, source_row_number, rejected_stage,
                    reason_codes, error_detail, raw_record
                ) FROM STDIN
            """) as copy:
                with staged.rejects.open("r", encoding="utf-8") as handle:
                    for line in handle:
                        row = json.loads(line)
                        copy.write_row((file_id, row["source_row_number"], "ingestion",
                                        row["reason_codes"], row["error_detail"], Jsonb(row["raw_record"])))
                        quarantined += 1

        count, max_id, first_slot, last_slot = conn.execute("""
            SELECT count(*), max(bronze_id), min(slot_bucket_ts), max(slot_bucket_ts)
            FROM bronze.application_metrics WHERE file_id=%s
        """, (file_id,)).fetchone()
        rejected_count = conn.execute("""
            SELECT count(*) FROM audit.quarantine WHERE file_id=%s AND rejected_stage='ingestion'
        """, (file_id,)).fetchone()[0]
        if (count != inserted or inserted != staged.rows_bronze
                or rejected_count != quarantined or quarantined != staged.rows_quarantined
                or inserted + quarantined != staged.rows_read
                or staged.rows_read != source.expected_rows):
            raise ValueError("Database row reconciliation failed; transaction rolled back")

        changed = conn.execute("""
            UPDATE audit.ingestion_log SET status='loaded', staging_path=%s,
                rows_read=%s, rows_bronze=%s, rows_quarantined=%s,
                min_slot_ts=%s, max_slot_ts=%s,
                completed_at=clock_timestamp(), updated_at=clock_timestamp(), last_error=NULL
            WHERE file_id=%s AND status='processing'
        """, (staged.parquet.resolve().relative_to(root.resolve()).as_posix(),
              staged.rows_read, inserted, quarantined, first_slot, last_slot, file_id))
        if changed.rowcount != 1:
            raise ValueError("Ledger transition failed")

        # A monitoring watermark, NOT a discovery/rejection filter.
        conn.execute("""
            INSERT INTO audit.pipeline_watermark AS target
                (pipeline_name, stream_key, last_event_ts, last_bronze_id, last_success_at)
            VALUES ('raw_to_bronze', %s, %s, %s, clock_timestamp())
            ON CONFLICT (pipeline_name, stream_key) DO UPDATE SET
                last_event_ts = GREATEST(target.last_event_ts, EXCLUDED.last_event_ts),
                last_bronze_id = GREATEST(target.last_bronze_id, EXCLUDED.last_bronze_id),
                last_success_at = clock_timestamp(),
                updated_at = clock_timestamp()
        """, (source.service_name, last_slot, max_id))


def ingest_file(conn, root: Path, source: SourceFile, verify_loaded: bool = False):
    # Identity mismatch must not mark an already-loaded original failed.
    file_id, claimed = claim_file(conn, source)
    if not claimed:
        if verify_loaded:
            verify_source(source)
        return None

    try:
        staged = stage_file(root, source)
        load_staged(conn, root, source, file_id, staged)
        return staged
    except Exception as exc:
        try:
            mark_failed(conn, file_id, exc)
        except Exception:
            print("Could not record failure (connection lost?). Processing status will be retried on restart.", flush=True)
        raise
