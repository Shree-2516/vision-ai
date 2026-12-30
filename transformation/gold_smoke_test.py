"""PostgreSQL integration test using real Bronze → Silver → Gold code; rollback only."""
from __future__ import annotations
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal
import uuid
import pandas as pd
from ingestion.discovery import ROOT
from ingestion.bronze_loader import connect
from .silver_processor import verify_and_lock as lock_silver,transform_file
from .silver_smoke_test import sample_record,add_volume,insert_test_file,require
from .gold_processor import verify_and_lock,refresh_selected
from .gold_rules import load_policy,KPIAccumulator,health_status,hour_key,day_key


def assert_group(conn,slot,period):
    if period=="hour":
        key,table,column=hour_key(slot),"hourly_kpi","hour_bucket_ts"
        where="slot_bucket_ts >= %s AND slot_bucket_ts < %s"
        params=(key,key+timedelta(hours=1))
    else:
        key,table,column=day_key(slot),"daily_kpi","slot_date"
        where="slot_date = %s"
        params=(key,)
    rows=conn.execute(f"""
        SELECT total_cases,failures,avg_trt_ms,p95_trt_ms
        FROM silver.application_metrics WHERE service_name='kyc-wrapper' AND {where}
    """,params).fetchall()
    acc=KPIAccumulator()
    for row in rows:
        acc.add(dict(zip(("total_cases","failures","avg_trt_ms","p95_trt_ms"),row)))
    expected=tuple(acc.metrics().values())
    actual=conn.execute(f"""
        SELECT observed_slots,total_cases,failures,failure_rate_pct,weighted_avg_trt_ms,max_slot_p95_trt_ms
        FROM gold.{table} WHERE service_name='kyc-wrapper' AND {column}=%s
    """,(key,)).fetchone()
    require(actual==expected,f"{period}: {actual} != {expected}")
    return actual


def suite(conn,policies):
    prefix="__gold_smoke__/"+uuid.uuid4().hex+"/"
    base=pd.Timestamp("2099-01-01 00:00",tz="Asia/Kolkata").to_pydatetime()
    require(conn.execute("""
        SELECT count(*) FROM silver.application_metrics
        WHERE service_name='kyc-wrapper' AND slot_bucket_ts >= %s
    """,(base,)).fetchone()[0]==0,"Choose another future test date; found existing QA-era data")
    old=sample_record("kyc-wrapper",base)
    newer=sample_record("kyc-wrapper",base+timedelta(minutes=5))
    old["ingested_at"]=newer["ingested_at"]+timedelta(minutes=10)
    correction=add_volume(old,37,15)
    bad=deepcopy(old)
    bad["event_id"]=str(uuid.uuid4())
    next_hour=sample_record("kyc-wrapper",base+timedelta(hours=1))
    next_day=sample_record("kyc-wrapper",base+timedelta(days=1))
    with conn.transaction(force_rollback=True):
        def submit(name,records,expected_changes,expected_groups):
            file_id=insert_test_file(conn,prefix,name,records)
            s=transform_file(conn,file_id)
            require((s.inserted,s.updated,s.skipped,s.quarantined)==expected_changes,
                    f"{name}: unexpected Silver result {s}")
            g=refresh_selected(conn,[file_id],policies)
            require((g.files,g.hours,g.days)==(1,*expected_groups),f"{name}: {g}")
            require(conn.execute("SELECT silver_gold_processed_at IS NOT NULL FROM audit.ingestion_log WHERE file_id=%s",
                                 (file_id,)).fetchone()[0],"Missing Gold checkpoint")
            print("PASS",name,"|",g,flush=True)
            return file_id

        first=submit("initial_partial_hour",[newer],(1,0,0,0),(1,1))
        require(assert_group(conn,base,"hour")[0]==1,"Partial hour must have one observed slot")
        submit("late_older_slot",[old],(1,0,0,0),(1,1))
        before=assert_group(conn,base,"hour")
        require(before[0]==2,"Expected two unique slots")
        submit("corrected_older_slot",[correction],(0,1,0,0),(1,1))
        after=assert_group(conn,base,"hour")
        require(after[0]==2 and after[1]==before[1]+37,"Correction did not replace old values")
        require(assert_group(conn,base,"day")==after,"Daily must match the only hour")
        submit("stale_replay",[old],(0,0,1,0),(1,1))
        require(assert_group(conn,base,"hour")==after,"Replay changed KPI")
        submit("invalid_unknown_event",[bad],(0,0,0,1),(0,0))
        require(assert_group(conn,base,"day")==after,"Rejected event changed KPI")
        latest=conn.execute("""
            SELECT latest_slot_ts,total_cases,failures,health_status FROM gold.application_health
            WHERE service_name='kyc-wrapper'
        """).fetchone()
        require(latest[0]==newer["slot_bucket_ts"],"Late correction regressed latest health")
        require(latest[3]==health_status(latest[1],latest[2],policies["kyc-wrapper"]),
                "Health policy differs from Python reference")
        print("PASS latest health after late correction",flush=True)
        submit("new_hour_and_new_day",[next_hour,next_day],(2,0,0,0),(2,2))
        require(assert_group(conn,base,"day")[0]==3,"Wrong daily coverage")
        require(assert_group(conn,base+timedelta(days=1),"day")[0]==1,"Wrong day boundary")
        assert_group(conn,base+timedelta(hours=1),"hour")
        assert_group(conn,base+timedelta(days=1),"hour")
        require(conn.execute("""
            SELECT latest_slot_ts FROM gold.application_health WHERE service_name='kyc-wrapper'
        """).fetchone()[0]==next_day["slot_bucket_ts"],"Latest health did not advance")
        # The same processed file must never be applied a second time.
        try:
            with conn.transaction():
                refresh_selected(conn,[first],policies)
        except ValueError as exc:
            require("already processed" in str(exc),"Wrong replay error")
        else:
            raise AssertionError("Processed Gold file accepted again")
        print("PASS Gold checkpoint prevents reprocessing",flush=True)

    require(conn.execute("SELECT count(*) FROM audit.ingestion_log WHERE source_path LIKE %s",
                         (prefix+"%",)).fetchone()[0]==0,"QA ledger leaked")
    require(conn.execute("""
        SELECT count(*) FROM gold.hourly_kpi WHERE service_name='kyc-wrapper' AND hour_bucket_ts >= %s
    """,(base,)).fetchone()[0]==0,"QA Gold hourly rows leaked")
    require(conn.execute("""
        SELECT count(*) FROM gold.daily_kpi WHERE service_name='kyc-wrapper' AND slot_date >= %s
    """,(day_key(base),)).fetchone()[0]==0,"QA Gold daily rows leaked")
    print("PASS all Gold database scenarios; all QA writes rolled back.",flush=True)


def main():
    with connect(ROOT) as conn:
        lock_silver(conn)
        verify_and_lock(conn)
        suite(conn,load_policy())


if __name__=="__main__":
    main()
