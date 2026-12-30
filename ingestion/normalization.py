"""Normalize mixed source files to one explicitly typed Parquet contract."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
from pathlib import Path
import csv
import json
import math
import tempfile
import uuid

import pyarrow as pa
import pyarrow.parquet as pq
from openpyxl import load_workbook

from .discovery import SourceFile, checksum, verify_source
from generation.generators.backfill_generator import SHARED_COLUMNS, TELEMETRY_COLUMNS

VERSION = "v1"
CHUNK_ROWS = 4096
NUMERIC = pa.decimal128(38, 8)
STAGING_SCHEMA = pa.schema([
    pa.field("source_path", pa.string(), nullable=False),
    pa.field("source_row_number", pa.int64(), nullable=False),
    pa.field("event_id", pa.string()),   # UUID text in Parquet, UUID in PostgreSQL
    pa.field("slot_date", pa.date32()),
    pa.field("slot_bucket_ts", pa.timestamp("us", tz="UTC")),
    pa.field("timeslot_fmt", pa.string()),
    pa.field("interval_minutes", pa.int16()),
    pa.field("service_name", pa.string()),
    pa.field("channel", pa.string()),
    pa.field("product", pa.string()),
    pa.field("process_name", pa.string()),
    pa.field("sub_process", pa.string()),
    pa.field("total_cases", pa.int32()),
    pa.field("failures", pa.int32()),
    pa.field("failure_rate_pct", NUMERIC),
    pa.field("avg_trt_ms", NUMERIC),
    pa.field("p95_trt_ms", NUMERIC),
    pa.field("top_error_code", pa.string()),
    pa.field("ingested_at", pa.timestamp("us", tz="UTC")),
    pa.field("telemetry_json", pa.string(), nullable=False),
])

INT_TELEMETRY = {
    "otp_timeout_cnt", "retry_count", "http_status_mode", "account_closed_cnt",
    "limit_exceeded_cnt", "liveness_fail_cnt", "low_quality_img_cnt",
    "password_protected_cnt", "schema_parse_fail_cnt", "network_drop_cnt",
    "skew_rotation_fail_cnt", "low_dpi_cnt", "fallback_to_manual_cnt",
}
NUM_TELEMETRY = {
    "name_match_score", "p99_trt_ms", "callback_delay_sec", "avg_similarity_score",
    "gpu_queue_wait_ms", "payload_size_kb", "avg_page_count", "prompt_tokens_avg",
    "completion_tokens_avg", "confidence_avg", "tokens_total_avg",
}
BOOL_TELEMETRY = {"cbs_downtime_flag"}


@dataclass
class RawRow:
    number: int
    payload: object
    error: str | None = None


@dataclass
class StageResult:
    directory: Path
    parquet: Path
    rejects: Path
    rows_read: int
    rows_bronze: int
    rows_quarantined: int


def json_safe(value):
    """Make native dates/Decimals and nonfinite floats safe for JSONB."""
    if isinstance(value, dict):
        return {json_safe(str(k)): json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(v) for v in value]
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, str):
        # PostgreSQL text/JSONB do not support literal NUL.
        return value.replace("\x00", "\\u0000").encode("utf-8", "backslashreplace").decode("utf-8")
    return value


def dump_json(value) -> str:
    # ASCII escaping also handles unusual Unicode in malformed source text.
    return json.dumps(json_safe(value), ensure_ascii=True, allow_nan=False, separators=(",", ":"))


def strict_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON key: {key}")
        result[key] = value
    return result


def read_rows(source: SourceFile):
    """Yield 1-based logical records. File-level failures abort the entire file."""
    path, fmt = source.path, source.source_format
    if fmt == "jsonl":
        with path.open("r", encoding="utf-8-sig") as handle:
            for number, line in enumerate(handle, 1):
                try:
                    value = json.loads(line, object_pairs_hook=strict_object)
                except (ValueError, json.JSONDecodeError) as exc:
                    yield RawRow(number, {"raw_text": line.rstrip("\r\n")}, f"INVALID_JSON: {exc}")
                    continue
                yield RawRow(number, value)
    elif fmt == "json":
        # One top-level JSON array. This source is ~74 MB in the full-year demo;
        # it is the only adapter that materializes a whole source file.
        with path.open("r", encoding="utf-8-sig") as handle:
            data = json.load(handle, object_pairs_hook=strict_object)
        if not isinstance(data, list):
            raise ValueError("Expected top-level JSON array")
        for number, value in enumerate(data, 1):
            yield RawRow(number, value)
    elif fmt == "csv":
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.reader(handle, strict=True)
            if tuple(next(reader, [])) != source.columns:
                raise ValueError("CSV header differs from manifest")
            for number, values in enumerate(reader, 1):
                if len(values) != len(source.columns):
                    yield RawRow(number, {"raw_fields": values}, "CSV_FIELD_COUNT")
                else:
                    yield RawRow(number, dict(zip(source.columns, values)))
    elif fmt == "xlsx":
        book = load_workbook(path, read_only=True, data_only=True)
        try:
            reader = book["monitoring"].iter_rows(values_only=True)
            if tuple(next(reader, [])) != source.columns:
                raise ValueError("XLSX header differs from manifest")
            for number, values in enumerate(reader, 1):
                if len(values) != len(source.columns):
                    yield RawRow(number, {"raw_fields": values}, "XLSX_FIELD_COUNT")
                else:
                    yield RawRow(number, dict(zip(source.columns, values)))
        finally:
            book.close()
    elif fmt == "parquet":
        parquet = pq.ParquetFile(path)
        if tuple(parquet.schema_arrow.names) != source.columns:
            raise ValueError("Parquet schema names differ from manifest")
        number = 0
        for batch in parquet.iter_batches(batch_size=CHUNK_ROWS):
            for value in batch.to_pylist():
                number += 1
                yield RawRow(number, value)
    else:
        raise ValueError(f"Unsupported source format: {fmt}")


def empty(value):
    return value is None or isinstance(value, str) and value == ""


def text(value):
    if empty(value):
        return None
    if not isinstance(value, str) or "\x00" in value:
        raise ValueError("expected text without NUL")
    # Reject lone surrogates that Arrow/PostgreSQL cannot encode.
    value.encode("utf-8")
    return value


def decimal_value(value):
    if empty(value):
        return None
    if isinstance(value, bool):
        raise ValueError("boolean is not numeric")
    number = Decimal(str(value))
    if not number.is_finite():
        raise ValueError("expected finite numeric")
    return number


def numeric(value):
    d = decimal_value(value)
    if d is None:
        return None
    with localcontext() as ctx:
        ctx.prec = 50
        q = d.quantize(Decimal("0.00000001"))
    if q != d or abs(q) >= Decimal(10) ** 30:
        raise ValueError("numeric outside decimal(38,8) without loss")
    return q


def integer(value, bits=32):
    d = decimal_value(value)
    if d is None:
        return None
    if d != d.to_integral_value() or not -(2 ** (bits - 1)) <= d < 2 ** (bits - 1):
        raise ValueError(f"expected signed {bits}-bit integer")
    return int(d)


def instant(value):
    if empty(value):
        return None
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        dt = datetime.fromisoformat(value)
    else:
        raise ValueError("expected ISO-8601 timestamp")
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("timestamp missing UTC offset")
    # PostgreSQL and the staging contract use microsecond precision.
    if hasattr(dt, "to_pydatetime"):
        dt = dt.to_pydatetime(warn=False)
    return dt.astimezone(timezone.utc)


def day(value):
    if empty(value):
        return None
    if isinstance(value, datetime):
        raise ValueError("expected date, not datetime")
    return value if isinstance(value, date) else date.fromisoformat(value)


def event_uuid(value):
    return None if empty(value) else str(uuid.UUID(str(value)))


def telemetry_value(key, value):
    """Cast known wire types when possible; keep bad semantic values for Silver."""
    if empty(value):
        return None
    try:
        if key in INT_TELEMETRY:
            return integer(value)
        if key in NUM_TELEMETRY:
            d = decimal_value(value)
            result = float(d)
            if not math.isfinite(result):
                raise ValueError("nonfinite telemetry")
            return result
        if key in BOOL_TELEMETRY:
            if isinstance(value, bool):
                return value
            if isinstance(value, str) and value.strip().lower() in {"true", "false"}:
                return value.strip().lower() == "true"
            raise ValueError("expected boolean")
        return value  # known text and any extra keys retain original value
    except (ValueError, TypeError, InvalidOperation, OverflowError):
        return value


CAST = {
    "event_id": event_uuid,
    "slot_date": day,
    "slot_bucket_ts": instant,
    "timeslot_fmt": text,
    "interval_minutes": lambda x: integer(x, 16),
    "service_name": text,
    "channel": text,
    "product": text,
    "process_name": text,
    "sub_process": text,
    "total_cases": integer,
    "failures": integer,
    "failure_rate_pct": numeric,
    "avg_trt_ms": numeric,
    "p95_trt_ms": numeric,
    "top_error_code": text,
    "ingested_at": instant,
}


def normalize(source: SourceFile, raw: RawRow) -> tuple[dict | None, dict | None]:
    def reject(code, detail):
        return None, {"source_row_number": raw.number, "reason_codes": [code],
                      "error_detail": detail[:2000], "raw_record": json_safe(raw.payload)}
    if raw.error:
        return reject("PARSE_ERROR", raw.error)
    if not isinstance(raw.payload, dict):
        return reject("NOT_OBJECT", "Expected a record object")
    result = {"source_path": source.source_path, "source_row_number": raw.number}
    for name, cast in CAST.items():
        try:
            result[name] = cast(raw.payload.get(name))
        except (ValueError, TypeError, InvalidOperation, OverflowError, UnicodeError) as exc:
            return reject("TYPE_CAST_ERROR", f"{name}: {exc}")
    telemetry = {key: telemetry_value(key, raw.payload.get(key))
                 for key in TELEMETRY_COLUMNS[source.service_name]}
    telemetry.update({key: telemetry_value(key, val) for key, val in raw.payload.items()
                      if key not in SHARED_COLUMNS and key not in telemetry})
    result["telemetry_json"] = dump_json(telemetry)
    return result, None


def stage_location(root: Path, source: SourceFile) -> Path:
    return root / "data" / "staging" / VERSION / (source.source_path + ".stage")


def existing_stage(directory: Path, source: SourceFile) -> StageResult:
    marker = json.loads((directory / "_stage_manifest.json").read_text(encoding="utf-8"))
    parquet, rejects = directory / "normalized.parquet", directory / "rejects.jsonl"
    if (marker["version"] != VERSION or marker["source_path"] != source.source_path
            or marker["source_sha256"] != source.sha256
            or marker["rows_read"] != source.expected_rows
            or marker["rows_bronze"] + marker["rows_quarantined"] != marker["rows_read"]
            or marker["parquet_sha256"] != checksum(parquet)
            or marker["rejects_sha256"] != checksum(rejects)
            or not pq.read_schema(parquet).equals(STAGING_SCHEMA)
            or pq.ParquetFile(parquet).metadata.num_rows != marker["rows_bronze"]):
        raise ValueError(f"Derived staging artifact inconsistent; inspect/remove only {directory} and retry")
    return StageResult(directory, parquet, rejects, marker["rows_read"],
                       marker["rows_bronze"], marker["rows_quarantined"])


def stage_file(root: Path, source: SourceFile) -> StageResult:
    """Verify immutable raw bytes, normalize in bounded chunks, publish atomically."""
    verify_source(source)
    final = stage_location(root, source)
    if final.exists():
        return existing_stage(final, source)
    final.parent.mkdir(parents=True, exist_ok=True)
    read, accepted, rejected = 0, 0, 0
    buffer = []
    with tempfile.TemporaryDirectory(prefix=".pending-", dir=final.parent) as tmp:
        staging = Path(tmp)
        parquet, rejects = staging / "normalized.parquet", staging / "rejects.jsonl"
        with pq.ParquetWriter(parquet, STAGING_SCHEMA, compression="snappy") as writer, \
                rejects.open("w", encoding="utf-8", newline="\n") as bad:
            for raw in read_rows(source):
                read += 1
                record, problem = normalize(source, raw)
                if problem is not None:
                    rejected += 1
                    bad.write(dump_json(problem) + "\n")
                else:
                    accepted += 1
                    buffer.append(record)
                    if len(buffer) >= CHUNK_ROWS:
                        writer.write_table(pa.Table.from_pylist(buffer, schema=STAGING_SCHEMA))
                        buffer.clear()
            if buffer:
                writer.write_table(pa.Table.from_pylist(buffer, schema=STAGING_SCHEMA))
        if read != source.expected_rows or read != accepted + rejected:
            raise ValueError(f"Row reconciliation failed: manifest={source.expected_rows}, read={read}, accepted={accepted}, rejected={rejected}")
        # Catch a source that changed while it was being parsed.
        verify_source(source)
        marker = {
            "version": VERSION, "source_path": source.source_path, "source_sha256": source.sha256,
            "rows_read": read, "rows_bronze": accepted, "rows_quarantined": rejected,
            "parquet_sha256": checksum(parquet), "rejects_sha256": checksum(rejects),
        }
        (staging / "_stage_manifest.json").write_text(json.dumps(marker, indent=2), encoding="utf-8")
        staging.rename(final)
    return StageResult(final, final / "normalized.parquet", final / "rejects.jsonl",
                       read, accepted, rejected)
