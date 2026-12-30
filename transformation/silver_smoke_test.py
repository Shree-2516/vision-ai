"""Opt-in PostgreSQL integration test. Everything is rolled back.

Run: python -m transformation.silver_smoke_test
Identity sequences can advance even though all QA rows are rolled back.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
import hashlib
import json
import uuid

import pandas as pd
from generation.generators.backfill_generator import generate_service, SERVICES, SHARED_COLUMNS, TELEMETRY_COLUMNS
from ingestion.discovery import SourceFile, ROOT
from ingestion.normalization import normalize, RawRow
from ingestion.bronze_loader import connect, bronze_tuple, BRONZE_COLUMNS
from .silver_processor import verify_and_lock, transform_file
from .silver_rules import IST, expected_uuid


def sample_record(service, slot, seed=42):
    """Generate one source record and pass it through the actual Stage 2.2 casts."""
    frame = generate_service(service,pd.DatetimeIndex([pd.Timestamp(slot)]),seed)
    raw = frame.to_dict(orient="records")[0]
    name = SERVICES[service][0]
    fixture = SourceFile(Path(name),"__silver_smoke__/"+name,"0"*64,0,1,service,
                         Path(name).suffix[1:],"live","quality_demo","fixture",
                         tuple(SHARED_COLUMNS+TELEMETRY_COLUMNS[service]))
    record,error = normalize(fixture,RawRow(1,raw))
    if error:
        raise ValueError(f"Smoke fixture normalization failed: {error}")
    return record


def as_bronze(record):
    out = dict(record)
    out["bronze_id"] = 1
    out["telemetry"] = json.loads(out.pop("telemetry_json"))
    return out


def add_volume(record, increment, extra_minutes=0):
    updated=deepcopy(record)
    updated["total_cases"]+=increment
    updated["failure_rate_pct"]=(Decimal(100)*updated["failures"]/updated["total_cases"]).quantize(
        Decimal("0.0001"),rounding=ROUND_HALF_UP)
    updated["ingested_at"]+=timedelta(minutes=extra_minutes)
    return updated


def insert_test_file(conn,prefix,name,rows):
    from psycopg.types.json import Jsonb
    path=prefix+name+".jsonl"
    file_id=conn.execute("""
        INSERT INTO audit.ingestion_log(
            source_path,file_sha256,source_format,source_kind,stream_mode,batch_id,
            service_name,file_size_bytes,expected_rows,rows_read,rows_bronze,status,attempt_count,completed_at
        ) VALUES (%s,%s,'jsonl','live','quality_demo',%s,'kyc-wrapper',0,%s,%s,%s,'loaded',1,clock_timestamp())
        RETURNING file_id
    """,(path,hashlib.sha256(path.encode()).hexdigest(),name,len(rows),len(rows),len(rows))).fetchone()[0]
    with conn.cursor() as cur:
        with cur.copy("COPY bronze.application_metrics ("+",".join(BRONZE_COLUMNS)+") FROM STDIN") as copy:
            for number,record in enumerate(rows,1):
                record=dict(record,source_row_number=number)
                copy.write_row(bronze_tuple(record,file_id,Jsonb))
    return file_id


def require(condition,message):
    if not condition:
        raise AssertionError(message)


def suite(conn):
    prefix="__silver_smoke__/"+uuid.uuid4().hex+"/"
    base=pd.Timestamp("2099-01-01 00:00",tz="Asia/Kolkata").to_pydatetime()
    old=sample_record("kyc-wrapper",base)
    newer=sample_record("kyc-wrapper",base+timedelta(minutes=5))
    old["ingested_at"]=newer["ingested_at"]+timedelta(minutes=10)
    correction=add_volume(old,10,15)
    conflicting=add_volume(correction,1)
    tie1=sample_record("kyc-wrapper",base+timedelta(minutes=10))
    tie2=add_volume(tie1,1)
    batch1=sample_record("kyc-wrapper",base+timedelta(minutes=15))
    batch2=add_volume(batch1,20,15)
    bad=deepcopy(old);bad["failures"]=bad["total_cases"]+1
    missing=deepcopy(old);missing["service_name"]=None

    # Avoid touching any existing synthetic demo at the same slots.
    require(conn.execute("""
        SELECT count(*) FROM silver.application_metrics
        WHERE service_name='kyc-wrapper' AND slot_bucket_ts >= %s
    """,(base,)).fetchone()[0]==0,"Existing future data: choose another smoke-test date in script")

    with conn.transaction(force_rollback=True):
        def check(name,rows,expected):
            file_id=insert_test_file(conn,prefix,name,rows)
            stats=transform_file(conn,file_id)
            actual=(stats.inserted,stats.updated,stats.skipped,stats.quarantined,stats.late_inserts)
            require(actual==expected,f"{name}: expected {expected}, got {actual}")
            require(transform_file(conn,file_id) is None,f"{name}: checkpoint failed")
            print(f"PASS {name}: insert/update/skip/quarantine/late = {actual}",flush=True)
            return file_id

        check("newer_slot",[newer],(1,0,0,0,0))
        check("genuine_late_slot",[old],(1,0,0,0,1))
        check("exact_replays",[old,old],(0,0,2,0,0))
        check("new_revision",[correction],(0,1,0,0,0))
        check("stale_revision",[old],(0,0,1,0,0))
        check("same_arrival_conflict",[conflicting],(0,0,0,1,0))
        check("within_file_tie_conflict",[tie1,tie2],(0,0,0,2,0))
        check("bad_counts_and_missing_service",[bad,missing],(0,0,0,2,0))
        check("rank_newest_within_file",[batch1,batch2],(1,0,1,0,0))

        current=conn.execute("""
            SELECT total_cases,failures,failure_rate_pct,ingested_at
            FROM silver.application_metrics WHERE event_id=%s
        """,(uuid.UUID(old["event_id"]),)).fetchone()
        require(current[0]==correction["total_cases"] and current[3]==correction["ingested_at"],
                "Corrected revision was not retained")
        expected_rate=(Decimal(100)*current[1]/current[0]).quantize(Decimal(".0001"),rounding=ROUND_HALF_UP)
        require(current[2]==expected_rate,"Generated percentage mismatch")
        count=conn.execute("""
            SELECT count(*) FROM silver.application_metrics
            WHERE service_name='kyc-wrapper' AND slot_bucket_ts >= %s
        """,(base,)).fetchone()[0]
        require(count==3,"Unexpected final Silver event count")
    require(conn.execute("SELECT count(*) FROM audit.ingestion_log WHERE source_path LIKE %s",
                         (prefix+"%",)).fetchone()[0]==0,"QA rows were not rolled back")
    require(conn.execute("SELECT count(*) FROM silver.application_metrics WHERE event_id=%s",
                         (uuid.UUID(old["event_id"]),)).fetchone()[0]==0,"Silver QA row was not rolled back")
    print("PASS: all nine DB scenarios; all temporary QA data rolled back.",flush=True)


def main():
    with connect(ROOT) as conn:
        verify_and_lock(conn)
        suite(conn)


if __name__=="__main__":
    main()
