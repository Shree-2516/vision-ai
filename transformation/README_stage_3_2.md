# Vision AI — Stage 3.2: Silver → Gold

This incremental patch adds only new Stage 3.2 files. Extract the ZIP inside your existing `D:\vision-ai` project root. No source data, .env, existing scripts or database tables are replaced. The existing Stage 2.1 Gold tables are reused; the Stage 3.1 Silver checkpoint must already exist.

## 1. Understand the flow

Raw mixed formats → standardized Parquet → Bronze → validated/deduplicated Silver → Gold (this stage) → FastAPI and Power BI (Stage 4).

- `gold.hourly_kpi`: one row per app per IST hour. 12 expected 5-minute slots.
- `gold.daily_kpi`: one row per app per IST date. 288 expected slots.
- `gold.application_health`: latest validated slot for each app with monitoring status.
- Three read-only views provide coverage, success rate and freshness. They are not extra storage tables.

A complete 2026 backfill of 365 days has 105,120 Silver slots per app, 525,600 total; 8,760 hourly rows/app, 43,800 total; 365 daily rows/app, 1,825 total; and 5 health rows. These are expected counts for complete historical data with no additional live slots.

## 2. Setup and tests

1. Stop the generator, ingestion, Silver and Gold watchers using Ctrl+C in their respective terminals.
2. Extract the ZIP inside your existing project (do not overwrite previous stage files).
3. Open pgAdmin Query Tool on database **vision-ai**. Open and execute the complete `transformation/sql/06_gold_setup.sql` (one-time additive migration, safe to rerun).
4. In PowerShell from project root with the existing venv active:

```powershell
python -m unittest discover -s tests -p "test_gold_rules.py" -v
python -m unittest discover -s tests -v
python -m transformation.gold_smoke_test
```

The last command uses PostgreSQL. It creates temporary QA records in a single rollback-only transaction using future synthetic slots and checks hourly/daily metrics, correction, late data, invalid data, replay/checkpoint and health. All QA row changes are rolled back (identity sequences may advance). It acquires Silver and Gold locks; stop watchers before running. The DB smoke test was provided but cannot be executed against your local PostgreSQL by the author.

## 3. Publish Gold

```powershell
python -m transformation.run_gold --source backfill
python -m transformation.run_gold --source live
python -m transformation.run_gold --source all
```

Re-run the third command. With no new Silver file, it should report batches=0, files=0. The canonical history is processed first; simulation live entry is gated until all five historical files are done. As in Stage 3.1, realtime and QA files are isolated from canonical history + simulation because the realtime clock overlaps the 2026 synthetic history. No new dependencies or environment variables.

Execute `transformation/sql/11_verify_gold.sql` in pgAdmin. It is read-only. All three mismatch counts should be zero when Silver and Gold are caught up and no other writers are changing Silver. The canonical pending_gold count should be zero, with no errors; test/realtime data remains isolated by the upstream scope.

## 4. KPI definitions

Totals and failures are sums of 5-minute counts. Failure rate = 100 × sum(failures) / sum(total cases). Do not average slot percentages. Success = total - failures. Latency = sum(total × average latency) / sum(total cases). Maximum slot P95 is the worst recorded slot-level P95, NOT a true percentile over all requests; the latter would require per-request measurements or mergeable distributions. A zero-traffic group has null rates and null latencies. Observed slot coverage = observed count / expected 5-minute slots (not uptime). In-progress hours/days naturally have partial coverage.

Hour and date are IST, independent of connection timezone. Use timestamp, never timeslot_fmt, as the chronological key.

## 5. Health policy

`transformation/config/health_thresholds.json` stores the portfolio demo policy. Failure count >= 80 OR rate >= 3% is CRITICAL; otherwise count >= 40 OR rate >= 1.5% is WARNING; otherwise HEALTHY. NO_TRAFFIC is classified first for a validated zero-request slot; UNKNOWN is shown in the view if no slot exists. These are configurable examples, not a verified employer policy. A service-specific override can supply any subset of the four default fields, using exact service names. Change policy version when changing thresholds.

```powershell
python -m transformation.run_gold --refresh-health
```

Use this to publish a policy change even with no new files. Freshness is a separate field: ALIGNED or BEHIND relative to the latest published event timestamp across apps, NO_DATA if no validated slot. This is NOT a wall-clock staleness SLA or proof an application is online. Simulated slots may be in the future. A late slot never takes precedence over a newer slot for health.

## 6. Incremental mechanism

The file ledger discovers Stage 3.1-complete files with silver_gold_processed_at IS NULL. It does NOT discard old timestamps. A batch selects up to 50 files by default. For each touched event ID that still exists in Silver, determine its IST hour and day; include rejected/stale versions conservatively if their event ID matches a current Silver row. Re-read the full affected groups from Silver, then use INSERT ON CONFLICT DO UPDATE to replace, not add to, existing aggregate values. Refresh health using latest Silver records. The data update, audit watermark and processed checkpoint are committed together. New Silver commits after the repeatable-read snapshot become eligible for subsequent scans. A group may already include newer Silver records from another pending file; processing that file later recomputes the group without adding the same counts twice. Gold is file-incremental, not a whole-table rebuild on each micro-batch.

The attempt counter persists before data processing; if the data transaction fails no Gold checkpoint is marked, and an error is logged. Retry after fixing the cause. One cooperating Gold worker is enforced via advisory lock. The session lock is released when its connection closes. Informational watermarks do not filter old events. This design assumes append-only Bronze and Silver insert/update (no manual deletion or key changes). Warehouse rebuild/deletion support and wall-clock SLA alerts are future enhancements.

## 7. Live demonstration (four PowerShell terminals)

First complete historical Gold. Then run the same simulation generator command from Stage 1.2, followed in separate terminals by:

```powershell
python -m ingestion.run_ingestion --source live --watch --poll-seconds 5
python -m transformation.run_silver --source live --watch --poll-seconds 5
python -m transformation.run_gold --source live --watch --poll-seconds 5
```

Use your existing generator command and simulation resume setting; do not overwrite previous immutable folders. Generate a fresh slot to see the checkpoints and KPIs advance. Gold reads PostgreSQL Silver, not raw files or staging Parquet. Stop the generator first, allow downstream watchers to catch up, then stop ingestion, Silver, and Gold. Ctrl+C preserves committed batches; retry remaining files after restart. For debugging limit to `--max-batches 1 --batch-files 5` in one-shot mode. If a Gold batch fails, watch exits with the error so the same bad batch does not spin indefinitely.

## 8. Files and responsibilities

- `gold_rules.py`: health policy validation and independent Python reference calculations.
- `gold_processor.py`: file selection, transaction, dirty group computation, audit.
- `run_gold.py`: batch or watcher CLI.
- `gold_smoke_test.py`: rollback-only DB integration scenarios.
- `config/health_thresholds.json`: editable policy.
- `sql/06_gold_setup.sql`: additive checkpoint instrumentation and views.
- `sql/07_gold_dirty_groups.sql`: current Silver events touched by pending files.
- `sql/08_refresh_hourly.sql`: hourly set-based upsert.
- `sql/09_refresh_daily.sql`: daily set-based upsert.
- `sql/10_refresh_health.sql`: latest health upsert.
- `sql/11_verify_gold.sql`: full read-only reconciliation.
- `tests/test_gold_rules.py`: offline tests.

Only SQL 06 is a manual migration; 07–10 are executed by the Python runner and depend on its temporary tables. Do not execute them separately in pgAdmin. SQL 11 is read-only verification.

Next stage: REST APIs, Power BI dashboard and alerting using Gold.
