"""Offline Silver-quality tests. Actual SQL merge tested by optional DB smoke."""
from copy import deepcopy
from datetime import datetime,timedelta,timezone
from decimal import Decimal
import unittest

from generation.generators.backfill_generator import SERVICES
from transformation.silver_rules import validate_and_clean,IST,expected_uuid,FAILURE_COUNTERS
from transformation.silver_smoke_test import sample_record,as_bronze

SLOT=datetime(2027,1,1,0,0,tzinfo=IST)


class SilverTests(unittest.TestCase):
    def row(self,service="kyc-wrapper"):
        return as_bronze(sample_record(service,SLOT))

    def test_all_five_services(self):
        for service in SERVICES:
            with self.subTest(service=service):
                d=validate_and_clean(self.row(service),service)
                self.assertEqual(d.reasons,[])
                self.assertEqual(d.record["event_id"],expected_uuid(service,SLOT))
                self.assertEqual(d.record["slot_bucket_ts"],SLOT.astimezone(timezone.utc))

    def test_repair_derived_fields(self):
        row=self.row()
        row.update(slot_date=None,timeslot_fmt="wrong",failure_rate_pct=Decimal("999"),
                   channel=" DIGITAL ")
        d=validate_and_clean(row,"kyc-wrapper")
        self.assertEqual(d.reasons,[])
        self.assertEqual(d.record["slot_date"],SLOT.date())
        self.assertEqual(d.record["timeslot_fmt"],"01-27, 00:00")
        self.assertTrue(d.record["repaired"])
        self.assertIn("DERIVED:failure_rate_pct",d.repairs)

    def test_counts_and_service_invalid(self):
        row=self.row()
        row["failures"]=row["total_cases"]+1
        row["service_name"]=None
        d=validate_and_clean(row,"kyc-wrapper")
        self.assertIsNone(d.record)
        self.assertIn("INVALID_COUNTS",d.reasons)
        self.assertIn("SERVICE_MISMATCH",d.reasons)

    def test_identity_and_manifest_integrity(self):
        row=self.row()
        row["event_id"]="00000000-0000-0000-0000-000000000000"
        row["channel"]="OTHER"
        d=validate_and_clean(row,"kyc-wrapper")
        self.assertIn("EVENT_ID_MISMATCH",d.reasons)
        self.assertIn("DIMENSION_MISMATCH:channel",d.reasons)
        self.assertIn("SERVICE_MISMATCH",validate_and_clean(self.row(),"banking-wrapper").reasons)

    def test_temporal_rules(self):
        row=self.row()
        row["ingested_at"]=SLOT
        self.assertIn("INVALID_SOURCE_ARRIVAL",validate_and_clean(row,"kyc-wrapper").reasons)
        row=self.row();row["slot_bucket_ts"]+=timedelta(minutes=2)
        self.assertIn("SLOT_NOT_5_MINUTE_ALIGNED",validate_and_clean(row,"kyc-wrapper").reasons)
        row=self.row();row["slot_bucket_ts"]=SLOT.replace(tzinfo=None)
        self.assertIn("INVALID_SLOT_TIMESTAMP",validate_and_clean(row,"kyc-wrapper").reasons)

    def test_telemetry_types_and_ranges(self):
        row=self.row("banking-wrapper")
        row["telemetry"]["cbs_downtime_flag"]="false"
        row["telemetry"]["p99_trt_ms"]=0
        row["telemetry"].pop("bank_code")
        d=validate_and_clean(row,"banking-wrapper")
        self.assertIn("TELEMETRY_BOOLEAN:cbs_downtime_flag",d.reasons)
        self.assertIn("TELEMETRY_P99_LT_P95",d.reasons)
        self.assertIn("TELEMETRY_MISSING:bank_code",d.reasons)

    def test_zero_volume_and_latency(self):
        row=self.row()
        row.update(total_cases=0,failures=0,avg_trt_ms=None,p95_trt_ms=None,
                   failure_rate_pct=None,top_error_code=None)
        row["telemetry"]["otp_timeout_cnt"]=0
        row["telemetry"]["retry_count"]=0
        self.assertFalse(validate_and_clean(row,"kyc-wrapper").reasons)
        row["avg_trt_ms"]=Decimal("0")
        self.assertIn("ZERO_VOLUME_LATENCY",validate_and_clean(row,"kyc-wrapper").reasons)

    def test_numeric_bounds(self):
        row=self.row()
        row["p95_trt_ms"]=Decimal("NaN")
        self.assertIn("INVALID_LATENCY",validate_and_clean(row,"kyc-wrapper").reasons)
        row=self.row()
        row["avg_trt_ms"]=Decimal("999999999999.999")
        row["p95_trt_ms"]=Decimal("999999999999.999")
        self.assertIn("LATENCY_OVERFLOW",validate_and_clean(row,"kyc-wrapper").reasons)


if __name__=="__main__":
    unittest.main()
