"""Gold KPI reference calculations and configurable health policy.

Runtime aggregates are computed in PostgreSQL, not in this Python module.
These functions are an independent, offline reference for testing.
"""
from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP, localcontext
from pathlib import Path
import json

from generation.generators.backfill_generator import SERVICES
from .silver_rules import IST

DEFAULT_POLICY_PATH = Path(__file__).resolve().parent / "config" / "health_thresholds.json"
FIELDS = {"warning_failure_count","warning_failure_rate_pct",
          "critical_failure_count","critical_failure_rate_pct"}


@dataclass(frozen=True)
class HealthPolicy:
    service_name: str
    version: str
    warning_count: int
    warning_rate: Decimal
    critical_count: int
    critical_rate: Decimal


def decimal(value):
    if isinstance(value,bool):
        raise ValueError("Boolean is not a numeric threshold")
    result=Decimal(str(value))
    if not result.is_finite():
        raise ValueError("Threshold must be finite")
    return result


def load_policy(path=DEFAULT_POLICY_PATH) -> dict[str, HealthPolicy]:
    config=json.loads(Path(path).read_text(encoding="utf-8"),parse_float=Decimal)
    if set(config)!={"version","default","services"}:
        raise ValueError("Health configuration must contain version, default and services")
    version=config["version"]
    defaults=config["default"]
    overrides=config["services"]
    if not isinstance(version,str) or not version.strip() or len(version)>100:
        raise ValueError("Policy version must be a nonempty string (max 100 characters)")
    if not isinstance(defaults,dict) or set(defaults)!=FIELDS:
        raise ValueError("Default policy must define all four threshold values")
    if not isinstance(overrides,dict) or set(overrides)-set(SERVICES):
        raise ValueError("Unknown application in health overrides")
    result={}
    for service in SERVICES:
        override=overrides.get(service,{})
        if not isinstance(override,dict) or set(override)-FIELDS:
            raise ValueError(f"Unknown threshold field for {service}")
        settings={**defaults,**override}
        warn_count,crit_count=settings["warning_failure_count"],settings["critical_failure_count"]
        if (type(warn_count) is not int or type(crit_count) is not int
                or not 1<=warn_count<crit_count<=2147483647):
            raise ValueError(f"Invalid failure-count thresholds for {service}")
        warn_rate=decimal(settings["warning_failure_rate_pct"])
        crit_rate=decimal(settings["critical_failure_rate_pct"])
        if not 0<=warn_rate<crit_rate<=100:
            raise ValueError(f"Invalid failure-rate thresholds for {service}")
        result[service]=HealthPolicy(service,version,warn_count,warn_rate,crit_count,crit_rate)
    return result


def rate(total: int, failures: int):
    if type(total) is not int or type(failures) is not int or not 0<=failures<=total:
        raise ValueError("Expected valid integer request and failure counts")
    with localcontext() as context:
        context.prec=50
        return None if total==0 else (Decimal(100)*failures/total).quantize(
            Decimal("0.0001"),rounding=ROUND_HALF_UP)


def health_status(total: int, failures: int, policy: HealthPolicy) -> str:
    percentage=rate(total,failures)
    if percentage is None:
        return "NO_TRAFFIC"
    if failures>=policy.critical_count or percentage>=policy.critical_rate:
        return "CRITICAL"
    if failures>=policy.warning_count or percentage>=policy.warning_rate:
        return "WARNING"
    return "HEALTHY"


def hour_key(slot: datetime) -> datetime:
    if slot.tzinfo is None or slot.utcoffset() is None:
        raise ValueError("Expected aware event timestamp")
    return slot.astimezone(IST).replace(minute=0,second=0,microsecond=0).astimezone(timezone.utc)


def day_key(slot: datetime):
    if slot.tzinfo is None or slot.utcoffset() is None:
        raise ValueError("Expected aware event timestamp")
    return slot.astimezone(IST).date()


@dataclass
class KPIAccumulator:
    observed_slots: int=0
    total_cases: int=0
    failures: int=0
    weighted_latency: Decimal=Decimal(0)
    max_p95: Decimal | None=None

    def add(self,row: dict):
        total,failures=row["total_cases"],row["failures"]
        if type(total) is not int or type(failures) is not int or not 0<=failures<=total:
            raise ValueError("Invalid counts in reference input")
        self.observed_slots+=1
        self.total_cases+=total
        self.failures+=failures
        if total:
            avg=decimal(row["avg_trt_ms"])
            p95=decimal(row["p95_trt_ms"])
            if not 0<=avg<=p95:
                raise ValueError("Invalid slot latencies")
            self.weighted_latency+=avg*total
            self.max_p95=p95 if self.max_p95 is None else max(self.max_p95,p95)
        elif row.get("avg_trt_ms") is not None or row.get("p95_trt_ms") is not None:
            raise ValueError("Zero-volume slot requires null latency")

    def metrics(self):
        with localcontext() as context:
            context.prec=50
            avg=None if not self.total_cases else (self.weighted_latency/self.total_cases).quantize(
                Decimal("0.01"),rounding=ROUND_HALF_UP)
        return {"observed_slots":self.observed_slots,"total_cases":self.total_cases,
                "failures":self.failures,"failure_rate_pct":rate(self.total_cases,self.failures),
                "weighted_avg_trt_ms":avg,"max_slot_p95_trt_ms":self.max_p95}


def aggregate(rows, period):
    if period not in {"hour","day"}:
        raise ValueError("Expected hour or day")
    groups={}
    for row in rows:
        bucket=hour_key(row["slot_bucket_ts"]) if period=="hour" else day_key(row["slot_bucket_ts"])
        key=(row["service_name"],bucket)
        groups.setdefault(key,KPIAccumulator()).add(row)
    return {key:val.metrics() for key,val in groups.items()}
