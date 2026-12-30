# Vision AI — Stage 4.1: FastAPI data serving

Prerequisites: Stage 3.2 Gold tables and the three Gold views exist in PostgreSQL database `vision-ai`. The earlier `.env` file and virtual environment already contain the DB credentials. The code is an additive patch; extract at the existing project root (e.g. D:\vision-ai). It contains no source data, credentials, DDL, or replacement threshold configurations.

## 1. Stop pipeline workers for a stable first test

Press Ctrl+C in the generator terminal first. Let ingestion process the last published batch, then stop ingestion; do the same for Silver and Gold in that order. Watch for zero pending files and no failures. If any work is pending, run one-shot ingestion, Silver and Gold commands in sequence from the root:

```powershell
python -m ingestion.run_ingestion --source live
python -m transformation.run_silver --source live
python -m transformation.run_gold --source live
```

PostgreSQL must remain running. Gold is persisted, so FastAPI works with the four workers stopped. If you edited health_thresholds.json during the Gold watch, the watcher retains its startup policy. With the Gold worker stopped run:

```powershell
python -m transformation.run_gold --refresh-health
```

That applies the current file without changing data from the serving application. The API returns the status already published by Gold; it does not independently classify thresholds.

## 2. Install only Stage 4.1 dependencies

From the project root in your active venv:

```powershell
python -m pip install -r serving/requirements_stage_4_1.txt
```

Keep your existing requirement.txt and other requirements files. No changes to PostgreSQL schemas are needed. Your existing .env uses PGHOST, PGPORT, PGDATABASE=vision-ai, PGUSER, PGPASSWORD. Never commit the password. The API reads configuration from the existing file/environment at first database access and caches the settings; restart FastAPI after editing .env.

## 3. Run offline and DB integration tests

```powershell
python -m unittest discover -s tests -p "test_serving_api.py" -v
python -m unittest discover -s tests -v
python -m serving.api_smoke_test
```

The first two commands use a recording test reader instead of connecting to the database. They check real FastAPI request processing, SQL parameterization/filter construction, response serialization, invalid inputs, pagination and 503 behavior. The integration command reads the real database, compares the API to direct Gold-table queries, and requires a complete 2026-01-01 KYC historical day and five published health snapshots. It does not insert/update/delete anything. Keep upstream writers paused for deterministic comparison.

## 4. Start FastAPI (one terminal)

```powershell
python -m uvicorn serving.main:app --host 127.0.0.1 --port 8000
```

Open your local browser at http://127.0.0.1:8000/docs for Swagger UI. Use Try it out → Execute on GET requests. Use http://127.0.0.1:8000/redoc for alternative API documentation.

## 5. Endpoints

| Route | Purpose |
|---|---|
| GET /healthz | HTTP process liveness; no database access |
| GET /readyz | Gold database/view accessibility, not data freshness |
| GET /api/v1/applications | List the five applications |
| GET /api/v1/kpi/hourly | Hourly Gold KPIs |
| GET /api/v1/kpi/daily | Daily Gold KPIs |
| GET /api/v1/health | Latest published Gold status of five applications |
| GET /api/v1/alerts/critical | Latest snapshots whose existing Gold health_status is CRITICAL |

Hourly and daily filters: service_name (exact enum), optional start_date/end_date (inclusive ISO YYYY-MM-DD IST calendar dates), limit (1..1000, default 100) and offset (0..1,000,000, default 0). Omit dates to return the latest rows in the dataset, including simulated future dates. Sort latest bucket/date first, service name ascending within a bucket. Hourly dates filter the indexed TIMESTAMPTZ bucket via an inclusive start and exclusive following-midnight bound. Daily dates use inclusive bounds.

KPI envelope: items, count (rows on this page, **not** total rows), limit, offset, has_more, next_offset. Follow next_offset with the same filters until it is null. This local-project offset pagination may shift while new rows arrive; for repeatable exports use a fixed closed historical date range and avoid concurrent corrections. All timestamps include +05:30 explicitly; integer counts stay integers, decimals such as rates and latencies are JSON numbers for dashboard use. Null rates/latencies mean unavailable or zero traffic; do not treat them as zeros. KPI coverage is observed slot count / expected slot count, not uptime.

Health and critical responses contain count and items, optionally filtered with service_name. UNKNOWN/NO_DATA means no published record, not healthy. freshness_status is the existing relative event-time Gold metric, not a wall-clock SLA. An empty critical response is normal (HTTP 200); it means no currently published CRITICAL snapshots. It is not an incident history, alert delivery mechanism, or guarantee of live availability.

## 6. Example URLs

```text
http://127.0.0.1:8000/healthz
http://127.0.0.1:8000/readyz
http://127.0.0.1:8000/api/v1/applications
http://127.0.0.1:8000/api/v1/kpi/hourly?service_name=kyc-wrapper&start_date=2026-01-01&end_date=2026-01-01&limit=12
http://127.0.0.1:8000/api/v1/kpi/daily?service_name=kyc-wrapper&start_date=2026-01-01&end_date=2026-01-31
http://127.0.0.1:8000/api/v1/health
http://127.0.0.1:8000/api/v1/health?service_name=URBAN%20Gen%20AI%20API_OCR
http://127.0.0.1:8000/api/v1/alerts/critical
```

PowerShell:

```powershell
Invoke-RestMethod 'http://127.0.0.1:8000/readyz'
(Invoke-RestMethod 'http://127.0.0.1:8000/api/v1/health').items | Format-Table
(Invoke-RestMethod 'http://127.0.0.1:8000/api/v1/alerts/critical').items | Format-Table
```

HTTP 200 = success, 422 = invalid query parameters, 503 = database unavailable. Use /readyz to diagnose missing credentials/permission/views or a stopped PostgreSQL service. If port 8000 is occupied, stop that unrelated server only if you own it, or choose 8001 and adjust the URL.

## 7. Restart live pipeline (five terminals total)

With FastAPI running in one terminal, resume the four already existing workers from the project root and active venv:

```powershell
python -m generation.generators.live_stream_generator --mode simulation --simulation-seconds 10
```

```powershell
python -m ingestion.run_ingestion --source live --watch --poll-seconds 5
```

```powershell
python -m transformation.run_silver --source live --watch --poll-seconds 5
```

```powershell
python -m transformation.run_gold --source live --watch --poll-seconds 5
```

The generator resumes the existing simulation folders (do not specify --start-slot). In Swagger UI call GET /api/v1/health again after one or more Gold commits. latest_slot_ts should move forward with the generated event time. Browser requests pull committed database values on each request; this is not a WebSocket or server push. /healthz remains independent of writer processes. When finished, stop the generator, drain ingestion then Silver then Gold, stop the four workers, and stop Uvicorn when the API is no longer needed.

## 8. Code map and design decisions

- db.py — reads existing .env, uses short-lived psycopg connections with read-only, timeout and IST session settings. No ETL advisory locks. Client errors are sanitized.
- schemas.py — Pydantic request and response contracts, application enumeration, date validation and numeric/timestamp serialization.
- repository.py — SELECTs from the existing Gold views. All user values are bound parameters; explicit column lists avoid leaking internal fields. Fetch limit+1 for pagination metadata.
- main.py — FastAPI routes, OpenAPI/Swagger, status codes and no-store cache response header.
- api_smoke_test.py — read-only PostgreSQL integration check with direct-table reconciliation.
- tests/test_serving_api.py — offline request/SQL tests.

For this local portfolio demo, one connection per SQL query is a simple starting point; no connection pool, API key, TLS, or public deployment is configured. Bind to 127.0.0.1 only. Session read-only is defense in depth, **not** a substitute for a dedicated least-privilege DB account; for public deployment add a separate SELECT-only database user, connection pooling, authentication, authorization and TLS. No new tables, no threshold override, no notification sending. Power BI connection and report design belong to Stage 4.2.
