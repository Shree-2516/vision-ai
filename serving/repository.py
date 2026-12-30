"""SQL repository: explicitly read from Stage 3.2 Gold views."""
from __future__ import annotations
from collections.abc import Callable
from .db import fetch_all
from .schemas import KpiFilters, ServiceName

KPI_COLUMNS = """service_name, observed_slots, expected_slots, slot_coverage_pct,
total_cases, failures, successful_cases, failure_rate_pct, success_rate_pct,
weighted_avg_trt_ms, max_slot_p95_trt_ms, refreshed_at"""
HEALTH_COLUMNS = """service_name, latest_slot_ts, reference_slot_ts, event_lag_minutes,
freshness_status, total_cases, failures, successful_cases, failure_rate_pct,
avg_trt_ms, p95_trt_ms, health_status, status_reason, refreshed_at"""


def kpi_query(period: str, filters: KpiFilters) -> tuple[str, tuple]:
    # SQL names and fragments are fixed in code. All client values are parameters.
    if period == "hourly":
        view, bucket = "gold.v_hourly_kpi", "hour_bucket_ts"
        # Filter the indexed TIMESTAMPTZ key (IST calendar dates).
        lower = "hour_bucket_ts >= (%s::date::timestamp AT TIME ZONE 'Asia/Kolkata')"
        upper = "hour_bucket_ts < ((%s::date + 1)::timestamp AT TIME ZONE 'Asia/Kolkata')"
    elif period == "daily":
        view, bucket = "gold.v_daily_kpi", "slot_date"
        lower, upper = "slot_date >= %s::date", "slot_date <= %s::date"
    else:
        raise ValueError("Unsupported KPI period")
    clauses = []
    params = []
    if filters.service_name is not None:
        clauses.append("service_name = %s")
        params.append(filters.service_name.value)
    if filters.start_date is not None:
        clauses.append(lower)
        params.append(filters.start_date)
    if filters.end_date is not None:
        clauses.append(upper)
        params.append(filters.end_date)
    where = " WHERE " + " AND ".join(clauses) if clauses else ""
    # Fetch one extra row to find has_more without an expensive COUNT query.
    params.extend((filters.limit + 1, filters.offset))
    sql = (f"SELECT {KPI_COLUMNS}, {bucket} FROM {view}{where} "
           f"ORDER BY {bucket} DESC, service_name ASC LIMIT %s OFFSET %s")
    return sql, tuple(params)


def health_query(service_name: ServiceName | None = None, *, critical_only: bool = False):
    clauses, params = [], []
    if service_name is not None:
        clauses.append("service_name = %s")
        params.append(service_name.value)
    if critical_only:
        clauses.append("health_status = %s")
        params.append("CRITICAL")
    where = " WHERE " + " AND ".join(clauses) if clauses else ""
    return (f"SELECT {HEALTH_COLUMNS} FROM gold.v_application_health{where} ORDER BY service_name ASC",
            tuple(params))


class GoldRepository:
    def __init__(self, reader: Callable = fetch_all):
        self.reader = reader

    def ready(self):
        # Validate all referenced columns/views AND SELECT permission, even with no records.
        self.reader(f"SELECT {KPI_COLUMNS}, hour_bucket_ts FROM gold.v_hourly_kpi LIMIT 0", ())
        self.reader(f"SELECT {KPI_COLUMNS}, slot_date FROM gold.v_daily_kpi LIMIT 0", ())
        self.reader(f"SELECT {HEALTH_COLUMNS} FROM gold.v_application_health LIMIT 0", ())

    def kpis(self, period: str, filters: KpiFilters) -> dict:
        sql, params = kpi_query(period, filters)
        rows = self.reader(sql, params)
        has_more = len(rows) > filters.limit
        items = rows[:filters.limit]
        return {"items": items, "count": len(items), "limit": filters.limit,
                "offset": filters.offset, "has_more": has_more,
                "next_offset": filters.offset + filters.limit if has_more else None}

    def health(self, service_name: ServiceName | None = None, *, critical_only: bool = False):
        return self.reader(*health_query(service_name, critical_only=critical_only))
