"""Offline tests: real FastAPI request handling and SQL construction with a fake reader."""
from __future__ import annotations
import unittest
from datetime import date, datetime, timezone
from decimal import Decimal
from fastapi.testclient import TestClient
from serving.db import DatabaseUnavailable
from serving.main import create_app
from serving.repository import GoldRepository, kpi_query, health_query
from serving.schemas import KpiFilters, ServiceName
from generation.generators.backfill_generator import SERVICES

UTC_SLOT = datetime(2026, 1, 1, 4, 30, tzinfo=timezone.utc)


def kpi_fixture(period="hourly"):
    row = dict(service_name="kyc-wrapper", observed_slots=12, expected_slots=12,
               slot_coverage_pct=Decimal("100.00"), total_cases=1000, failures=19,
               successful_cases=981, failure_rate_pct=Decimal("1.9000"),
               success_rate_pct=Decimal("98.1000"), weighted_avg_trt_ms=Decimal("820.00"),
               max_slot_p95_trt_ms=Decimal("1000.00"), refreshed_at=UTC_SLOT)
    if period == "hourly":
        row["hour_bucket_ts"] = UTC_SLOT
    else:
        row.update(slot_date=date(2026, 1, 1), observed_slots=288, expected_slots=288)
    return row


def health_fixture(service="kyc-wrapper", status="CRITICAL"):
    return dict(service_name=service, latest_slot_ts=UTC_SLOT,
                reference_slot_ts=UTC_SLOT, event_lag_minutes=Decimal("0"),
                freshness_status="ALIGNED", total_cases=1000, failures=40,
                successful_cases=960, failure_rate_pct=Decimal("4.0000"),
                avg_trt_ms=Decimal("500.00"), p95_trt_ms=Decimal("900.00"),
                health_status=status, status_reason="Example Gold policy result",
                refreshed_at=UTC_SLOT)


class RecordingReader:
    def __init__(self):
        self.calls = []
        self.rows = []
        self.fail = False

    def __call__(self, sql, params):
        self.calls.append((sql, params))
        if self.fail:
            raise DatabaseUnavailable()
        return self.rows if not sql.endswith("LIMIT 0") else []


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.reader = RecordingReader()
        self.client = TestClient(create_app(GoldRepository(self.reader)))
        self.addCleanup(self.client.close)

    def test_liveness_no_db(self):
        self.reader.fail = True
        result = self.client.get("/healthz")
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.json()["status"], "ok")
        self.assertEqual(self.reader.calls, [])

    def test_ready_validates_three_gold_views(self):
        self.assertEqual(self.client.get("/readyz").json()["gold_views"], 3)
        self.assertEqual(len(self.reader.calls), 3)
        for (sql, _), view in zip(self.reader.calls, ("v_hourly_kpi","v_daily_kpi","v_application_health")):
            self.assertIn("gold." + view, sql)
            self.assertTrue(sql.endswith("LIMIT 0"))

    def test_applications_match_generator(self):
        result = self.client.get("/api/v1/applications")
        self.assertEqual(result.status_code, 200)
        self.assertEqual(set(result.json()["items"]), set(SERVICES))
        self.assertEqual(result.json()["count"], 5)

    def test_hourly_serializes_ist_and_numeric_fields(self):
        self.reader.rows = [kpi_fixture()]
        result = self.client.get("/api/v1/kpi/hourly", params={"service_name":"kyc-wrapper"})
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.headers["cache-control"], "no-store")
        data = result.json()
        row = data["items"][0]
        self.assertEqual(row["hour_bucket_ts"], "2026-01-01T10:00:00+05:30")
        self.assertEqual(row["refreshed_at"], "2026-01-01T10:00:00+05:30")
        self.assertEqual(row["failure_rate_pct"], 1.9)
        self.assertIs(type(row["failure_rate_pct"]), float)
        self.assertIs(type(row["total_cases"]), int)
        self.assertFalse(data["has_more"])

    def test_daily_date_filters_and_pagination(self):
        self.reader.rows = [kpi_fixture("daily"), kpi_fixture("daily")]
        result = self.client.get("/api/v1/kpi/daily", params={
            "start_date":"2026-01-01", "end_date":"2026-01-31", "limit":1, "offset":2})
        self.assertEqual(result.status_code, 200)
        data = result.json()
        self.assertEqual(data["count"], 1)
        self.assertEqual(data["items"][0]["slot_date"], "2026-01-01")
        self.assertTrue(data["has_more"])
        self.assertEqual(data["next_offset"], 3)
        sql, params = self.reader.calls[-1]
        self.assertIn("slot_date >= %s::date AND slot_date <= %s::date", sql)
        self.assertEqual(params, (date(2026, 1, 1), date(2026, 1, 31), 2, 2))

    def test_empty_kpi_page(self):
        result = self.client.get("/api/v1/kpi/hourly").json()
        self.assertEqual(result, {"items":[], "count":0, "limit":100, "offset":0,
                                  "has_more":False, "next_offset":None})

    def test_health_filter(self):
        self.reader.rows = [health_fixture("URBAN Gen AI API_OCR","WARNING")]
        r = self.client.get("/api/v1/health", params={"service_name":"URBAN Gen AI API_OCR"})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["items"][0]["health_status"], "WARNING")
        sql, params = self.reader.calls[-1]
        self.assertIn("service_name = %s", sql)
        self.assertEqual(params, ("URBAN Gen AI API_OCR",))

    def test_critical_query_no_recomputed_threshold(self):
        self.reader.rows = [health_fixture()]
        r = self.client.get("/api/v1/alerts/critical")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["items"][0]["health_status"], "CRITICAL")
        sql, params = self.reader.calls[-1]
        self.assertIn("health_status = %s", sql)
        self.assertEqual(params, ("CRITICAL",))

    def test_no_critical_alerts_is_success(self):
        r = self.client.get("/api/v1/alerts/critical")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json(), {"items": [], "count": 0})

    def test_unknown_health_nulls(self):
        row = health_fixture("photo-match","UNKNOWN")
        for key in ("latest_slot_ts","total_cases","failures","successful_cases","failure_rate_pct",
                    "avg_trt_ms","p95_trt_ms","event_lag_minutes","refreshed_at"):
            row[key] = None
        row["freshness_status"] = "NO_DATA"
        self.reader.rows = [row]
        r = self.client.get("/api/v1/health")
        self.assertEqual(r.status_code, 200)
        self.assertIsNone(r.json()["items"][0]["failure_rate_pct"])
        self.assertEqual(r.json()["items"][0]["freshness_status"], "NO_DATA")

    def test_zero_traffic_nullable_kpi(self):
        row = kpi_fixture()
        for key in ("total_cases","failures","successful_cases"):
            row[key] = 0
        for key in ("failure_rate_pct","success_rate_pct","weighted_avg_trt_ms","max_slot_p95_trt_ms"):
            row[key] = None
        self.reader.rows = [row]
        r = self.client.get("/api/v1/kpi/hourly")
        self.assertEqual(r.status_code, 200)
        self.assertIsNone(r.json()["items"][0]["failure_rate_pct"])

    def test_invalid_filters_return_422_without_database(self):
        path = "/api/v1/kpi/hourly"
        cases = [{"limit":0},{"limit":1001},{"offset":-1},{"start_date":"not-a-date"},
                 {"start_date":"2026-02-01","end_date":"2026-01-01"},
                 {"service_name":"unknown"},{"service_name":"x' OR 1=1 --"},{"limti":10}]
        for params in cases:
            with self.subTest(params=params):
                self.assertEqual(self.client.get(path,params=params).status_code,422)
        self.assertEqual(self.reader.calls, [])

    def test_invalid_health_service(self):
        self.assertEqual(self.client.get("/api/v1/health", params={"service_name":"unknown"}).status_code,422)

    def test_database_failure_sanitized_503(self):
        self.reader.fail = True
        for path in ("/readyz","/api/v1/kpi/hourly","/api/v1/health","/api/v1/alerts/critical"):
            r = self.client.get(path)
            self.assertEqual(r.status_code,503)
            self.assertIn("Gold database unavailable",r.json()["detail"])
            self.assertEqual(r.headers["cache-control"],"no-store")

    def test_no_write_route_and_openapi(self):
        self.assertEqual(self.client.post("/api/v1/kpi/hourly",json={}).status_code,405)
        docs = self.client.get("/openapi.json").json()
        self.assertIn("/api/v1/alerts/critical",docs["paths"])
        self.assertTrue(all(set(methods)=={"get"} for methods in docs["paths"].values()))


class QueryTests(unittest.TestCase):
    def test_hourly_date_ist_boundaries_parameterized(self):
        f = KpiFilters(service_name=ServiceName.URBAN,start_date=date(2026,1,1),
                       end_date=date(2026,1,1),limit=12)
        sql, params = kpi_query("hourly",f)
        self.assertIn("FROM gold.v_hourly_kpi",sql)
        self.assertIn("hour_bucket_ts >= (%s::date::timestamp AT TIME ZONE 'Asia/Kolkata')",sql)
        self.assertIn("hour_bucket_ts < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Kolkata')",sql)
        self.assertIn("ORDER BY hour_bucket_ts DESC, service_name ASC",sql)
        self.assertNotIn(ServiceName.URBAN.value,sql)
        self.assertEqual(params,(ServiceName.URBAN.value,date(2026,1,1),date(2026,1,1),13,0))

    def test_only_start_date(self):
        sql, params = kpi_query("daily",KpiFilters(start_date=date(2026,1,1)))
        self.assertIn("WHERE slot_date >= %s::date",sql)
        self.assertNotIn("slot_date <=",sql)
        self.assertEqual(params,(date(2026,1,1),101,0))

    def test_only_end_date(self):
        sql, params = kpi_query("daily",KpiFilters(end_date=date(2026,5,1)))
        self.assertIn("WHERE slot_date <= %s::date",sql)
        self.assertEqual(params,(date(2026,5,1),101,0))

    def test_critical_service_bound(self):
        sql, params = health_query(ServiceName.RURAL,critical_only=True)
        self.assertIn("service_name = %s AND health_status = %s",sql)
        self.assertEqual(params,(ServiceName.RURAL.value,"CRITICAL"))

    def test_invalid_period_never_constructs_sql(self):
        with self.assertRaises(ValueError):
            kpi_query("anything else",KpiFilters())


if __name__ == "__main__":
    unittest.main()
