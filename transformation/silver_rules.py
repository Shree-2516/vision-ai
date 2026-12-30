"""Pure, deterministic Bronze -> Silver rules; test without PostgreSQL."""
from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, localcontext
import json
import uuid

from generation.generators.backfill_generator import SERVICES, TELEMETRY_COLUMNS, NAMESPACE
from ingestion.normalization import INT_TELEMETRY, NUM_TELEMETRY, BOOL_TELEMETRY

IST = timezone(timedelta(hours=5, minutes=30))
FIVE_MINUTES = timedelta(minutes=5)
MAX_LATENCY = Decimal("1000000000000")  # NUMERIC(14,2), exclusive
SCORE_KEYS = {"name_match_score","avg_similarity_score","confidence_avg"}
NULLABLE_TELEMETRY = {"error_category","error_code_primary"}
FAILURE_COUNTERS = {
    "kyc-wrapper": ["otp_timeout_cnt"],
    "banking-wrapper": ["account_closed_cnt","limit_exceeded_cnt"],
    "photo-match": ["liveness_fail_cnt","low_quality_img_cnt"],
    "URBAN Gen AI API_OCR": ["password_protected_cnt","schema_parse_fail_cnt"],
    "RURAL Gen AI API_OCR": ["network_drop_cnt","skew_rotation_fail_cnt","low_dpi_cnt"],
}
CANDIDATE_COLUMNS = [
    "event_id","slot_date","slot_bucket_ts","timeslot_fmt","interval_minutes",
    "service_name","channel","product","process_name","sub_process",
    "total_cases","failures","avg_trt_ms","p95_trt_ms","top_error_code",
    "ingested_at","telemetry","source_bronze_id","source_row_number","repaired",
]


@dataclass
class Decision:
    record: dict | None
    reasons: list[str]
    repairs: list[str]


def finite_number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        return None
    try:
        d = Decimal(str(value))
        return d if d.is_finite() else None
    except (InvalidOperation, ValueError):
        return None


def aware(value):
    return isinstance(value, datetime) and value.tzinfo is not None and value.utcoffset() is not None


def nonblank(value):
    return isinstance(value, str) and bool(value.strip())


def normalize_text(value):
    return value.strip() if nonblank(value) else None


def expected_uuid(service, slot):
    return uuid.uuid5(NAMESPACE, f"{service}|{slot.astimezone(IST).isoformat()}")


def check_telemetry(service, payload, total, failures, p95):
    if not isinstance(payload, dict):
        return ["TELEMETRY_NOT_OBJECT"]
    reasons = []
    keys = TELEMETRY_COLUMNS[service]
    for key in keys:
        value = payload.get(key)
        if key not in payload or (value is None and key not in NULLABLE_TELEMETRY):
            reasons.append("TELEMETRY_MISSING:" + key)
            continue
        if value is None:
            continue
        if key in INT_TELEMETRY:
            num = finite_number(value)
            if num is None or num != num.to_integral_value() or num < 0 or num > 2147483647:
                reasons.append("TELEMETRY_INTEGER:" + key)
            elif key == "http_status_mode" and not 100 <= num <= 599:
                reasons.append("TELEMETRY_HTTP_STATUS")
        elif key in NUM_TELEMETRY:
            num = finite_number(value)
            if num is None or num < 0 or (key in SCORE_KEYS and num > 1):
                reasons.append("TELEMETRY_NUMERIC:" + key)
        elif key in BOOL_TELEMETRY:
            if type(value) is not bool:
                reasons.append("TELEMETRY_BOOLEAN:" + key)
        elif not nonblank(value):
            reasons.append("TELEMETRY_TEXT:" + key)

    # Cross-field checks apply only when the relevant values are meaningful.
    counts = [finite_number(payload.get(key)) for key in FAILURE_COUNTERS[service]]
    if failures is not None and all(x is not None for x in counts) and sum(counts) > failures:
        reasons.append("TELEMETRY_FAILURE_COUNTS_GT_FAILURES")
    retry = finite_number(payload.get("retry_count"))
    if total is not None and retry is not None and retry > total:
        reasons.append("TELEMETRY_RETRIES_GT_TOTAL")
    fallback = finite_number(payload.get("fallback_to_manual_cnt"))
    if failures is not None and fallback is not None and fallback > failures:
        reasons.append("TELEMETRY_FALLBACK_GT_FAILURES")
    p99 = finite_number(payload.get("p99_trt_ms"))
    if p95 is not None and p99 is not None and p99 < p95:
        reasons.append("TELEMETRY_P99_LT_P95")
    return reasons


def validate_and_clean(row: dict, manifest_service: str) -> Decision:
    """Reject non-derivable business errors, repair deterministic display/KPI fields.

    Preserve the original Bronze row. Only the emitted Silver candidate changes.
    """
    errors, repairs = [], []
    out = {}
    for name in ("service_name","channel","product","process_name","sub_process","top_error_code"):
        original = row.get(name)
        value = normalize_text(original)
        out[name] = value
        if original != value:
            repairs.append("NORMALIZED:" + name)

    service = out["service_name"]
    if service not in SERVICES or service != manifest_service:
        errors.append("SERVICE_MISMATCH")
    else:
        config = SERVICES[service]
        for name, expected in zip(("channel","product","process_name","sub_process"), config[1:5]):
            if out[name] != expected:
                errors.append("DIMENSION_MISMATCH:" + name)

    slot = row.get("slot_bucket_ts")
    slot_ok = aware(slot)
    if not slot_ok:
        errors.append("INVALID_SLOT_TIMESTAMP")
    else:
        local = slot.astimezone(IST)
        if local.minute % 5 or local.second or local.microsecond:
            errors.append("SLOT_NOT_5_MINUTE_ALIGNED")
            slot_ok = False
        out["slot_bucket_ts"] = slot.astimezone(timezone.utc)
        out["slot_date"] = local.date()
        out["timeslot_fmt"] = local.strftime("%d-%y, %H:%M")
        if row.get("slot_date") != out["slot_date"]:
            repairs.append("DERIVED:slot_date")
        if row.get("timeslot_fmt") != out["timeslot_fmt"]:
            repairs.append("DERIVED:timeslot_fmt")
    if row.get("interval_minutes") != 5:
        errors.append("INVALID_INTERVAL")
    out["interval_minutes"] = 5

    ident = row.get("event_id")
    try:
        ident = uuid.UUID(str(ident))
    except (ValueError, TypeError, AttributeError):
        ident = None
    if ident is None or (slot_ok and service in SERVICES and ident != expected_uuid(service, slot)):
        errors.append("EVENT_ID_MISMATCH")
    out["event_id"] = ident

    arrival = row.get("ingested_at")
    if not aware(arrival) or (slot_ok and arrival < slot + FIVE_MINUTES):
        errors.append("INVALID_SOURCE_ARRIVAL")
    else:
        out["ingested_at"] = arrival.astimezone(timezone.utc)

    total, failures = row.get("total_cases"), row.get("failures")
    counts_ok = (type(total) is int and type(failures) is int and
                 0 <= failures <= total <= 2147483647)
    if not counts_ok:
        errors.append("INVALID_COUNTS")
    out["total_cases"], out["failures"] = total, failures
    if counts_ok:
        with localcontext() as ctx:
            ctx.prec = 38
            rate = None if total == 0 else (Decimal(100) * failures / total).quantize(
                Decimal("0.0001"), rounding=ROUND_HALF_UP)
        # Derived, not trusted. PostgreSQL generated column recomputes the same formula.
        supplied = finite_number(row.get("failure_rate_pct"))
        if supplied != rate or (rate is None and row.get("failure_rate_pct") is not None):
            repairs.append("DERIVED:failure_rate_pct")
        if failures == 0 and out["top_error_code"] is not None:
            out["top_error_code"] = None
            repairs.append("DERIVED:top_error_code")
        if failures > 0 and out["top_error_code"] is None:
            errors.append("MISSING_ERROR_CODE")

    avg, p95 = finite_number(row.get("avg_trt_ms")), finite_number(row.get("p95_trt_ms"))
    if counts_ok and total == 0:
        if row.get("avg_trt_ms") is not None or row.get("p95_trt_ms") is not None:
            errors.append("ZERO_VOLUME_LATENCY")
        out["avg_trt_ms"] = out["p95_trt_ms"] = None
    else:
        if avg is None or p95 is None or not 0 <= avg <= p95 < MAX_LATENCY:
            errors.append("INVALID_LATENCY")
        else:
            with localcontext() as ctx:
                ctx.prec = 38
                a, p = avg.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP), p95.quantize(
                    Decimal("0.01"), rounding=ROUND_HALF_UP)
            if p >= MAX_LATENCY:
                errors.append("LATENCY_OVERFLOW")
            out["avg_trt_ms"], out["p95_trt_ms"] = a, p
            if a != avg or p != p95:
                repairs.append("ROUNDED:latency")

    payload = row.get("telemetry")
    if service in SERVICES:
        errors.extend(check_telemetry(service, payload, total if counts_ok else None,
                                      failures if counts_ok else None, p95))
    out["telemetry"] = payload
    out["source_bronze_id"] = row.get("bronze_id")
    out["source_row_number"] = row.get("source_row_number")
    out["repaired"] = bool(repairs)
    return Decision(None if errors else out, errors, repairs)


def json_record(row):
    """JSON-safe diagnostic copy; authoritative source remains immutable Bronze."""
    return json.loads(json.dumps(row, default=str, ensure_ascii=True, allow_nan=False))
