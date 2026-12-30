"""Run: python -m uvicorn serving.main:app --host 127.0.0.1 --port 8000"""
from __future__ import annotations
from typing import Annotated
from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse
from .db import DatabaseUnavailable
from .repository import GoldRepository
from .schemas import (ApplicationHealth, DailyKpi, HealthCheck, HourlyKpi,
                      Items, KpiFilters, Page, ReadinessCheck, ServiceName)


def create_app(repository: GoldRepository | None = None) -> FastAPI:
    api = FastAPI(
        title="Vision AI Monitoring API",
        description=(
            "Read-only Gold data for five synthetic applications. "
            "All timestamps use IST (+05:30). Critical alerts are the latest "
            "published Gold health snapshots, not an alert history."
        ),
        version="1.0.0",
    )
    repo = repository if repository is not None else GoldRepository()

    @api.middleware("http")
    async def prevent_stale_cache(request: Request, call_next):
        response = await call_next(request)
        if request.url.path.startswith("/api/") or request.url.path in {"/readyz", "/healthz"}:
            response.headers["Cache-Control"] = "no-store"
        return response

    @api.exception_handler(DatabaseUnavailable)
    async def database_error(request: Request, exc: DatabaseUnavailable):
        return JSONResponse(status_code=503, content={
            "detail": "Gold database unavailable. Check PostgreSQL, .env and Stage 3.2 setup."
        }, headers={"Cache-Control": "no-store"})

    @api.get("/", tags=["System"], include_in_schema=False)
    def root():
        return {"service": "Vision AI Monitoring API", "version": "1.0.0",
                "documentation": "/docs", "readiness": "/readyz"}

    @api.get("/healthz", response_model=HealthCheck, tags=["System"])
    def healthz():
        # Liveness: the HTTP process responds, independent of PostgreSQL.
        return {"status": "ok", "service": "vision-ai"}

    @api.get("/readyz", response_model=ReadinessCheck, tags=["System"],
             responses={503: {"description": "Gold database unavailable"}})
    def readyz():
        repo.ready()
        return {"status": "ready", "database": "vision-ai", "gold_views": 3}

    @api.get("/api/v1/applications", response_model=Items[ServiceName], tags=["Applications"])
    def applications():
        return {"items": list(ServiceName), "count": len(ServiceName)}

    @api.get("/api/v1/kpi/hourly", response_model=Page[HourlyKpi], tags=["KPIs"],
             responses={503: {"description": "Gold database unavailable"}})
    def hourly_kpis(filters: Annotated[KpiFilters, Query()]):
        return repo.kpis("hourly", filters)

    @api.get("/api/v1/kpi/daily", response_model=Page[DailyKpi], tags=["KPIs"],
             responses={503: {"description": "Gold database unavailable"}})
    def daily_kpis(filters: Annotated[KpiFilters, Query()]):
        return repo.kpis("daily", filters)

    @api.get("/api/v1/health", response_model=Items[ApplicationHealth], tags=["Applications"],
             responses={503: {"description": "Gold database unavailable"}})
    def application_health(service_name: ServiceName | None = None):
        rows = repo.health(service_name)
        return {"items": rows, "count": len(rows)}

    @api.get("/api/v1/alerts/critical", response_model=Items[ApplicationHealth], tags=["Alerts"],
             responses={503: {"description": "Gold database unavailable"}})
    def critical_alerts(service_name: ServiceName | None = None):
        rows = repo.health(service_name, critical_only=True)
        return {"items": rows, "count": len(rows)}

    return api


app = create_app()
