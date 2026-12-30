Data BFL :

1. kyc-wrapper data
2. banking-wrapper data
3. photo-match data
4. URBAN Gen AI API_OCR data
5. RURAL Gen AI API_OCR

# Vision AI — local data engineering portfolio

## Phase 1: data contract and historical generation

An educational, synthetic application-monitoring workload. No actual employer
data, identifiers, credentials, customer details, or internal metrics are used.
No cloud or PostgreSQL connection is required for generation.

### Requirements and time grain

- Source range: 2026-01-01 00:00 IST to 2026-12-31 23:55 IST inclusive.
- One five-minute aggregate per application and slot: 365 × 288 = 105,120
  per application, or **525,600** across five source files.
- Time zone: Asia/Kolkata (UTC+05:30). 2026 timestamps are synthetic, including
  dates in the future relative to the generation date.
- Logical grain: (service_name, slot_bucket_ts, channel, product, process_name,
  sub_process). This phase fixes the four dimensions for each application,
  hence (service_name, slot_bucket_ts) is sufficient for the deterministic UUID5
  in this version. If dimensions later vary per slot, include them in the ID.
- The time slot is the start of a five-minute period. Simulated arrival is
  1–60 seconds after the period ends. No real wall-clock data is collected.
- All slot dates and the display labels are derived in IST.
- The display value "DD-YY, HH:MM" is NOT an identifier (month is omitted).

### Folder stages

```text
vision-ai/
├── data/                              # immutable source landing files
│   ├── live/                          # reserved for future live generator
│   └── quality_samples/               # optional isolated test inputs
├── generation/generators/
│   ├── backfill_generator.py
│   └── validate_backfill.py
├── ingestion/                         # future stage: Raw → Bronze
├── transformation/                    # future stage: Bronze → Silver → Gold
├── serving/                           # future stage: FastAPI, Power BI
├── tests/test_backfill.py
├── requirement.txt
└── README.md
```

Database will be named `vision-ai` (quote the name in SQL as needed).
Do not connect or create database schemas yet. The eventual architecture is
filesystem Raw (original mixed formats) → PostgreSQL Bronze (one common record
envelope, typed shared columns + JSONB telemetry) → Silver (validated unique
business grain) → Gold (analytic tables/views). Bronze must keep ingestion
metadata and preserve duplicates/corrections for Silver to resolve. For the requested uniform physical file format, the planned ingestion stage
will normalize each source to a common Parquet staging contract before loading
PostgreSQL Bronze. This is a design choice for the portfolio, not a requirement
of PostgreSQL. Preserve raw originals; staging is rebuildable. Native
PostgreSQL table storage is neither CSV nor Parquet.

### Source mapping and serialization contract

| Application | Source file | Physical structure |
|---|---|---|
| kyc-wrapper | kyc-wrapper.jsonl | One JSON object per line |
| banking-wrapper | banking-wrapper.csv | CSV with header |
| photo-match | photo-match.parquet | Columnar format, typed timestamp with timezone/date |
| URBAN Gen AI API_OCR | urban-gen-ai-api-ocr.json | JSON array of records |
| RURAL Gen AI API_OCR | rural-gen-ai-api-ocr.xlsx | XLSX, sheet named monitoring |

In all sources, the canonical shared fields are:

| Field | Canonical database type (later) | Meaning |
|---|---|---|
| event_id | UUID | Stable logical record identity |
| slot_date | DATE | IST date |
| slot_bucket_ts | TIMESTAMPTZ | Event-time / incremental watermark |
| timeslot_fmt | TEXT | Display label only |
| interval_minutes | SMALLINT | Always 5 |
| service_name | TEXT | Source application |
| channel | TEXT | Fictional channel dimension |
| product | TEXT | Fictional business product dimension |
| process_name | TEXT | Fictional process dimension |
| sub_process | TEXT | Fictional subprocess dimension |
| total_cases | INTEGER | Request count per slot |
| failures | INTEGER | Failed cases, 0 to total_cases |
| failure_rate_pct | NUMERIC | 100 × failures / total_cases, rounded to 4 decimals |
| avg_trt_ms | NUMERIC | Simulated average latency (ms) |
| p95_trt_ms | NUMERIC | Simulated 95th-percentile latency (ms) |
| top_error_code | TEXT nullable | Synthetic dominant error category |
| ingested_at | TIMESTAMPTZ | Source-reported simulated arrival time, not actual pipeline load time |

Each product also includes exactly the telemetry columns from the project
brief. Counts are integers, flags booleans, scores in [0, 1], latency in ms
unless named `_sec`, page/token averages and payload numeric, categories text.
Each row's product-specific attributes are aggregated summary labels or values,
not customer-level or request-level dimensions. The detailed column lists
are in TELEMETRY_COLUMNS in the code and in the generated manifest.

Parquet stores native timestamps with the offset zone and date values.
JSON, JSONL, CSV and XLSX encode the two timestamps as ISO-8601 text, e.g.
2026-01-01T00:00:00+05:30. Excel cannot store offset-aware datetime values
directly. The date is YYYY-MM-DD text for those four formats. Missing error
codes are null in JSON/Parquet and blank in CSV/Excel. Boolean wire
representations may differ. Bronze will explicitly parse and cast them into
the contract types; the generator intentionally does not create uniform files. The next ingestion
phase will produce the planned normalized Parquet staging files.

### Setup on Windows

Open a terminal in your existing vision-ai project root. Copy the supplied
files, preserving their paths. Do not replace your existing .env.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirement.txt
```

Python 3.11+ recommended (tested with Python 3.12). If activation is blocked,
use `.\.venv\Scripts\python.exe` instead of activating.

### Step 1: Small test (one day)

```powershell
python -m unittest discover -s tests -v
python generation/generators/backfill_generator.py --start-date 2026-01-01 --end-date 2026-01-01 --output-dir data/smoke_test --quality-examples
python generation/generators/validate_backfill.py --data-dir data/smoke_test
```

Expect 288 records/file and 1,440 total. Keep smoke_test out of the later ingestion scan.

### Step 2: Full-year generation

```powershell
python generation/generators/backfill_generator.py --quality-examples
python generation/generators/validate_backfill.py
```

The default dates produce 105,120 rows in each file (525,600 total). The
generator calculates the dates; it never hard-codes a row count. The manifest
contains schema/field names, ranges, sizes and checksums. The generator
refuses to overwrite existing files unless you deliberately add --overwrite.
Use --seed to choose a different synthetic realization. Repeat the same
seed and range for deterministic values/IDs (file bytes, particularly Excel,
may differ). Baseline generation is not intended to stitch independently
generated date ranges with identical metric values for overlapping slots.
Future live/correction reconciliation will use stable event IDs.

### Synthetic realism

Time-of-day and weekday/weekend traffic patterns, per-application volumes
and latency, stochastic failures and multi-slot incident windows simulate
monitoring behavior. All quantities and error labels are illustrative.
The baseline has no bad/null-required rows or duplicate logical events.
Top error is blank/null on zero failures. Failure percentage is calculated
from counts, not independently sampled. Metrics are synthetic summaries,
not measured percentiles from individual request traces.

### Data-quality test cases

The optional flag --quality-examples creates six isolated rows per application
in data/quality_samples, using the corresponding native format. In order:
original, exact duplicate, null service_name, failures > total_cases, late
replay, corrected row (same logical event_id and newer ingested_at).
These are deliberately not part of the 525,600 baseline rows. The future
ingestion runner must explicitly select the quality_samples files for tests,
not discover them as normal input. The late example is a replay of a baseline
event; for a genuine unseen late-arrival test, withhold its original record
or simulate a missing slot in the future live source.

### Boundary to Phase 2

We have not authored the live generator or connected to PostgreSQL. It will
support accelerated simulated time starting 2027-01-01 00:00 IST, and a
wall-clock mode for closed current five-minute slots. The actual-time mode
can overlap the historical range (because 2026 is not finished at authoring
time), so the future pipeline must define overlap and correction semantics
rather than counting overlaps as new events. Historical and live files will
use the same contract, with actual load metadata added at Bronze.

In PostgreSQL, store absolute instants as TIMESTAMPTZ and set session
timezone to Asia/Kolkata for display. Distinguish source ingested_at from
pipeline_loaded_at. A watermark alone cannot guarantee late-file ingestion;
the next stage will use a file ledger + overlap/replay strategy.

When deriving Gold failure rates, use SUM(failures)/SUM(total_cases), not the
average of slot percentages. Aggregate average latency using total_cases as
weights where comparable; global p95 cannot be reconstructed exactly from
per-slot p95 metrics.

