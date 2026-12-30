"""Read-only PostgreSQL integration test. Pause writers before reconciliation.

Run from the project root: python -m serving.api_smoke_test
No web server is needed: TestClient uses the actual FastAPI application and DB adapter.
"""
from __future__ import annotations
from datetime import date
from fastapi.testclient import TestClient
from .db import fetch_all
from .main import app
from .schemas import ServiceName, IST


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def get(client, path, params=None):
    result = client.get(path, params=params)
    require(result.status_code == 200, f"{path}: HTTP {result.status_code}: {result.text}")
    return result.json()


def suite(client):
    require(get(client, "/healthz")["status"] == "ok", "Liveness failed")
    require(get(client, "/readyz")["gold_views"] == 3, "Gold readiness failed")
    expected_services = {service.value for service in ServiceName}
    require(set(get(client, "/api/v1/applications")["items"]) == expected_services,
            "Incorrect applications")
    print("PASS liveness, readiness and application catalogue", flush=True)

    # Known full historical IST day. Independent direct-table SQL checks API output.
    day,service = date(2026,1,1),"kyc-wrapper"
    filters = {"service_name":service,"start_date":day.isoformat(),"end_date":day.isoformat()}
    hourly = get(client,"/api/v1/kpi/hourly",{**filters,"limit":100})
    expected_hourly = fetch_all("""
        SELECT hour_bucket_ts,observed_slots,total_cases,failures,failure_rate_pct,
               weighted_avg_trt_ms,max_slot_p95_trt_ms FROM gold.hourly_kpi
        WHERE service_name=%s AND hour_bucket_ts >= (%s::date::timestamp AT TIME ZONE 'Asia/Kolkata')
          AND hour_bucket_ts < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Kolkata')
        ORDER BY hour_bucket_ts DESC
    """,(service,day,day))
    require(hourly["count"] == len(expected_hourly) == 24,
            "Expected 24 hourly rows for full historical 2026-01-01")
    require(not hourly["has_more"],"Full day should fit within 100 rows")
    for actual,expected in zip(hourly["items"],expected_hourly):
        require(actual["hour_bucket_ts"] == expected["hour_bucket_ts"].astimezone(IST).isoformat(),
                "Hourly timestamp mismatch (IST)")
        for key in ("observed_slots","total_cases","failures"):
            require(actual[key] == expected[key],f"Hourly {key} mismatch")
        for key in ("failure_rate_pct","weighted_avg_trt_ms","max_slot_p95_trt_ms"):
            n = None if expected[key] is None else float(expected[key])
            require(actual[key] == n,f"Hourly {key} mismatch")
    print("PASS hourly endpoint reconciles with 24 stored hourly rows", flush=True)

    daily=get(client,"/api/v1/kpi/daily",filters)
    expected_daily=fetch_all("""
        SELECT slot_date, observed_slots,total_cases,failures,failure_rate_pct,
               weighted_avg_trt_ms,max_slot_p95_trt_ms FROM gold.daily_kpi
        WHERE service_name=%s AND slot_date=%s
    """,(service,day))
    require(daily["count"]==len(expected_daily)==1,"Expected 1 daily row")
    actual=daily["items"][0]
    expected=expected_daily[0]
    require(actual["slot_date"]==day.isoformat(),"Daily date mismatch")
    for key in ("observed_slots","total_cases","failures"):
        require(actual[key]==expected[key]==sum(r[key] for r in hourly["items"]),
                f"Daily/hourly reconciliation failed: {key}")
    for key in ("failure_rate_pct","weighted_avg_trt_ms","max_slot_p95_trt_ms"):
        require(actual[key]==(None if expected[key] is None else float(expected[key])),
                f"Daily {key} mismatch")
    print("PASS daily endpoint reconciles with Gold and hourly sums",flush=True)

    first=get(client,"/api/v1/kpi/hourly",{**filters,"limit":2})
    second=get(client,"/api/v1/kpi/hourly",{**filters,"limit":2,"offset":first["next_offset"]})
    require(first["has_more"] and first["next_offset"]==2,"Pagination metadata mismatch")
    require(first["items"]+second["items"]==hourly["items"][:4],"Pagination mismatch")
    print("PASS deterministic historical pagination",flush=True)

    health=get(client,"/api/v1/health")
    require(health["count"]==5 and {row["service_name"] for row in health["items"]}==expected_services,
            "Expected five health rows")
    direct=fetch_all("""
        SELECT service_name,latest_slot_ts,health_status,total_cases,failures
        FROM gold.application_health ORDER BY service_name
    """)
    require(len(direct)==5,"Expected all five published application snapshots")
    snapshots={row["service_name"]:row for row in direct}
    for row in health["items"]:
        expected=snapshots[row["service_name"]]
        require(row["latest_slot_ts"]==expected["latest_slot_ts"].astimezone(IST).isoformat(),"Health slot mismatch")
        for key in ("health_status","total_cases","failures"):
            require(row[key]==expected[key],f"Health {key} mismatch")
    print("PASS application health matches latest stored Gold snapshots",flush=True)

    critical=get(client,"/api/v1/alerts/critical")
    expected_critical={row["service_name"] for row in direct if row["health_status"]=="CRITICAL"}
    require({r["service_name"] for r in critical["items"]}==expected_critical and
            critical["count"]==len(expected_critical),"Critical set mismatch")
    require(all(r["health_status"]=="CRITICAL" for r in critical["items"]),
            "Noncritical row appeared in critical endpoint")
    print(f"PASS critical alerts match Gold ({critical['count']} active)",flush=True)
    require(client.get("/api/v1/kpi/hourly",params={"limit":1001}).status_code==422,
            "Expected invalid limit rejection")
    print("PASS validation. All PostgreSQL API smoke checks passed; no data modified.",flush=True)


def main():
    with TestClient(app) as client:
        suite(client)


if __name__=="__main__":
    main()
