"""Offline tests run without a PostgreSQL connection."""
import json
import tempfile
import unittest
from datetime import datetime,timedelta,timezone
from decimal import Decimal
from pathlib import Path
from transformation.gold_rules import (DEFAULT_POLICY_PATH,load_policy,rate,health_status,
                                      hour_key,day_key,aggregate,KPIAccumulator)


class GoldRulesTests(unittest.TestCase):
    def setUp(self):
        self.policies=load_policy()
        self.policy=self.policies["kyc-wrapper"]
        self.slot=datetime.fromisoformat("2027-01-01T00:00:00+05:30")

    def row(self,total,failures,avg,p95,minute=0,service="kyc-wrapper"):
        return dict(service_name=service,slot_bucket_ts=self.slot+timedelta(minutes=minute),
                    total_cases=total,failures=failures,avg_trt_ms=avg,p95_trt_ms=p95)

    def test_policy_all_services(self):
        self.assertEqual(len(self.policies),5)
        self.assertEqual(self.policy.critical_rate,Decimal("3"))

    def test_weighted_kpis(self):
        rows=[self.row(100,10,100,200),self.row(900,9,900,1000,5)]
        m=next(iter(aggregate(rows,"hour").values()))
        self.assertEqual(m,dict(observed_slots=2,total_cases=1000,failures=19,
                                failure_rate_pct=Decimal("1.9000"),
                                weighted_avg_trt_ms=Decimal("820.00"),max_slot_p95_trt_ms=Decimal(1000)))

    def test_zero_volume(self):
        m=next(iter(aggregate([self.row(0,0,None,None)],"day").values()))
        self.assertEqual(m["observed_slots"],1)
        self.assertIsNone(m["weighted_avg_trt_ms"])
        self.assertIsNone(m["failure_rate_pct"])
        self.assertIsNone(m["max_slot_p95_trt_ms"])
        self.assertEqual(health_status(0,0,self.policy),"NO_TRAFFIC")

    def test_zero_volume_mixed_with_active(self):
        m=next(iter(aggregate([self.row(0,0,None,None),self.row(10,1,50,100,5)],"hour").values()))
        self.assertEqual(m["weighted_avg_trt_ms"],Decimal(50))
        self.assertEqual(m["observed_slots"],2)

    def test_critical_inclusive_or(self):
        self.assertEqual(health_status(10000,80,self.policy),"CRITICAL")
        self.assertEqual(health_status(100,3,self.policy),"CRITICAL")
        self.assertEqual(health_status(1000,100,self.policy),"CRITICAL")

    def test_warning_inclusive_or(self):
        self.assertEqual(health_status(10000,40,self.policy),"WARNING")
        self.assertEqual(health_status(1000,15,self.policy),"WARNING")
        self.assertEqual(health_status(1000,14,self.policy),"HEALTHY")

    def test_ist_midnight_and_hour(self):
        self.assertEqual(hour_key(self.slot),datetime(2026,12,31,18,30,tzinfo=timezone.utc))
        self.assertEqual(str(day_key(self.slot)),"2027-01-01")
        self.assertNotEqual(day_key(self.slot-timedelta(minutes=5)),day_key(self.slot))
        self.assertNotEqual(hour_key(self.slot+timedelta(minutes=55)),hour_key(self.slot+timedelta(minutes=60)))

    def test_group_by_service_and_hour(self):
        rows=[self.row(20,1,30,40),self.row(20,1,30,40,60),
              self.row(20,1,30,40,0,"photo-match")]
        self.assertEqual(len(aggregate(rows,"hour")),3)
        self.assertEqual(len(aggregate(rows,"day")),2)

    def test_recompute_late_or_corrected_slot(self):
        original=self.row(100,4,50,100)
        late=self.row(300,6,100,200,-5)
        newer=self.row(400,8,200,300,5)
        fixed=self.row(200,2,75,150)
        self.assertEqual(len(aggregate([original,late,newer],"day")),2)
        m=next(iter(aggregate([fixed,newer],"hour").values()))
        self.assertEqual((m["observed_slots"],m["total_cases"],m["failures"]),(2,600,10))

    def test_invalid_counts(self):
        with self.assertRaises(ValueError):
            rate(3,4)

    def test_policy_override_and_validation(self):
        config=json.loads(DEFAULT_POLICY_PATH.read_text())
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"policy.json"
            config["services"]["kyc-wrapper"]={"critical_failure_rate_pct":2}
            path.write_text(json.dumps(config))
            self.assertEqual(health_status(100,2,load_policy(path)["kyc-wrapper"]),"CRITICAL")
            config["services"]["kyc-wrapper"]={"critical_failure_count":1}
            path.write_text(json.dumps(config))
            with self.assertRaises(ValueError):
                load_policy(path)


if __name__=="__main__":
    unittest.main()
