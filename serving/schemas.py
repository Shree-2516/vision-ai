"""Public API contracts; timestamps are explicit IST and counts stay integers."""
from __future__ import annotations
from datetime import date, timedelta, timezone
from enum import Enum
from typing import Annotated, Generic, TypeVar, Literal
from pydantic import (AfterValidator, AwareDatetime, BaseModel, ConfigDict,
                      Field, model_validator)

IST = timezone(timedelta(hours=5, minutes=30))
ISTDateTime = Annotated[AwareDatetime, AfterValidator(lambda dt: dt.astimezone(IST))]


class ServiceName(str, Enum):
    KYC = "kyc-wrapper"
    BANKING = "banking-wrapper"
    PHOTO = "photo-match"
    URBAN = "URBAN Gen AI API_OCR"
    RURAL = "RURAL Gen AI API_OCR"


class HealthStatus(str, Enum):
    HEALTHY = "HEALTHY"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"
    NO_TRAFFIC = "NO_TRAFFIC"
    UNKNOWN = "UNKNOWN"


class Freshness(str, Enum):
    ALIGNED = "ALIGNED"
    BEHIND = "BEHIND"
    NO_DATA = "NO_DATA"


class KpiFilters(BaseModel):
    model_config = ConfigDict(extra="forbid")
    service_name: ServiceName | None = Field(None, description="Exact application name")
    start_date: date | None = Field(None, description="First IST calendar date, inclusive")
    end_date: date | None = Field(None, description="Last IST calendar date, inclusive")
    limit: int = Field(100, ge=1, le=1000, description="Maximum rows per page")
    offset: int = Field(0, ge=0, le=1_000_000, description="Rows to skip")

    @model_validator(mode="after")
    def check_dates(self):
        if self.start_date and self.end_date and self.start_date > self.end_date:
            raise ValueError("start_date must be on or before end_date")
        return self


class KpiRow(BaseModel):
    service_name: ServiceName
    observed_slots: int
    expected_slots: int
    slot_coverage_pct: float
    total_cases: int
    failures: int
    successful_cases: int
    failure_rate_pct: float | None
    success_rate_pct: float | None
    weighted_avg_trt_ms: float | None
    max_slot_p95_trt_ms: float | None
    refreshed_at: ISTDateTime


class HourlyKpi(KpiRow):
    hour_bucket_ts: ISTDateTime


class DailyKpi(KpiRow):
    slot_date: date


class ApplicationHealth(BaseModel):
    service_name: ServiceName
    latest_slot_ts: ISTDateTime | None
    reference_slot_ts: ISTDateTime | None
    event_lag_minutes: float | None
    freshness_status: Freshness
    total_cases: int | None
    failures: int | None
    successful_cases: int | None
    failure_rate_pct: float | None
    avg_trt_ms: float | None
    p95_trt_ms: float | None
    health_status: HealthStatus
    status_reason: str
    refreshed_at: ISTDateTime | None


T = TypeVar("T")


class Page(BaseModel, Generic[T]):
    items: list[T]
    count: int
    limit: int
    offset: int
    has_more: bool
    next_offset: int | None


class Items(BaseModel, Generic[T]):
    items: list[T]
    count: int


class HealthCheck(BaseModel):
    status: Literal["ok"]
    service: str


class ReadinessCheck(BaseModel):
    status: Literal["ready"]
    database: Literal["vision-ai"]
    gold_views: int
