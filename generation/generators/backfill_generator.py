"""Generate synthetic 5-minute monitoring backfill in five source formats.

Run from the project root:
    python generation/generators/backfill_generator.py
No database connection, private data, or cloud service is used.
"""
from __future__ import annotations

import argparse
from datetime import date, timedelta
import hashlib
import json
from pathlib import Path
import tempfile
import uuid

import numpy as np
import pandas as pd
from openpyxl import Workbook

ROOT = Path(__file__).resolve().parents[2]
TZ = "Asia/Kolkata"
NAMESPACE = uuid.UUID("c990763f-18fb-4567-9302-447efc4fe192")
SHARED_COLUMNS = [
    "event_id", "slot_date", "slot_bucket_ts", "timeslot_fmt",
    "interval_minutes", "service_name", "channel", "product",
    "process_name", "sub_process", "total_cases", "failures",
    "failure_rate_pct", "avg_trt_ms", "p95_trt_ms",
    "top_error_code", "ingested_at",
]
# Names, business dimensions and rates are fictional demo assumptions.
# filename, channel, business product, process, subprocess, daytime requests,
# baseline error probability, baseline latency in ms, error labels.
SERVICES = {
    "kyc-wrapper": (
        "kyc-wrapper.jsonl", "DIGITAL", "KYC", "ONBOARDING", "IDENTITY_VERIFY",
        240, .009, 420, ["OTP_TIMEOUT", "AUTH_FAILED", "VENDOR_TIMEOUT"]),
    "banking-wrapper": (
        "banking-wrapper.csv", "DIGITAL", "BANKING", "BANK_VERIFY", "ACCOUNT_VERIFY",
        180, .008, 550, ["LIMIT_EXCEEDED", "ACCOUNT_CLOSED", "CBS_TIMEOUT"]),
    "photo-match": (
        "photo-match.parquet", "DIGITAL", "PHOTO_MATCH", "IDENTITY_VERIFY", "FACE_MATCH",
        120, .012, 850, ["LOW_QUALITY", "LIVENESS_FAIL", "MODEL_TIMEOUT"]),
    "URBAN Gen AI API_OCR": (
        "urban-gen-ai-api-ocr.json", "URBAN", "OCR", "DOCUMENT_PROCESSING", "EXTRACTION",
        155, .012, 1400, ["PASSWORD_PROTECTED", "SCHEMA_PARSE", "MODEL_TIMEOUT"]),
    "RURAL Gen AI API_OCR": (
        "rural-gen-ai-api-ocr.xlsx", "RURAL", "OCR", "DOCUMENT_PROCESSING", "EXTRACTION",
        105, .018, 1750, ["NETWORK_DROP", "LOW_DPI", "SKEW_ROTATION"]),
}
TELEMETRY_COLUMNS = {
    "kyc-wrapper": ["kyc_mode", "vendor_code", "auth_type", "otp_timeout_cnt",
                    "name_match_score", "retry_count", "http_status_mode", "error_category"],
    "banking-wrapper": ["rail_type", "bank_code", "switch_gateway", "cbs_downtime_flag",
                        "account_closed_cnt", "limit_exceeded_cnt", "p99_trt_ms",
                        "callback_delay_sec", "error_code_primary"],
    "photo-match": ["model_version", "source_doc_type", "avg_similarity_score",
                    "liveness_fail_cnt", "low_quality_img_cnt", "gpu_queue_wait_ms", "payload_size_kb"],
    "URBAN Gen AI API_OCR": ["doc_type", "model_endpoint", "avg_page_count",
                             "password_protected_cnt", "schema_parse_fail_cnt",
                             "prompt_tokens_avg", "completion_tokens_avg",
                             "confidence_avg", "region_tag"],
    "RURAL Gen AI API_OCR": ["doc_type", "language_code", "model_endpoint",
                             "network_drop_cnt", "skew_rotation_fail_cnt", "low_dpi_cnt",
                             "fallback_to_manual_cnt", "confidence_avg", "tokens_total_avg",
                             "state_cluster"],
}
TIME_COLUMNS = ["slot_bucket_ts", "ingested_at"]


def make_slots(start: date, end: date) -> pd.DatetimeIndex:
    """All slots from start midnight through end 23:55, inclusive."""
    if start > end:
        raise ValueError("start-date must not be after end-date")
    return pd.date_range(
        start=pd.Timestamp(start, tz=TZ),
        end=pd.Timestamp(end + timedelta(days=1), tz=TZ),
        freq="5min", inclusive="left",
    )


def stable_event_id(service: str, slot: pd.Timestamp) -> str:
    """A stable ID for the logical row; corrections retain this ID."""
    return str(uuid.uuid5(NAMESPACE, f"{service}|{slot.isoformat()}"))


def incident_profile(slots: pd.DatetimeIndex, rng: np.random.Generator):
    """Occasional correlated failure/latency windows, not IID error spikes."""
    n = len(slots)
    severity = np.zeros(n)
    # Average roughly 1 synthetic incident every 14 days (at least one in a
    # long run). Incidents last 15–90 minutes, with varying severity.
    count = max(1, n // (288 * 14)) if n >= 288 else 0
    for _ in range(count):
        start = int(rng.integers(0, n))
        duration = int(rng.integers(3, 19))
        stop = min(n, start + duration)
        severity[start:stop] = np.maximum(severity[start:stop], rng.uniform(.12, .90))
    return severity


def generate_service(service: str, slots: pd.DatetimeIndex, seed: int) -> pd.DataFrame:
    """Create one row per timestamp for one application."""
    filename, channel, product, process, subprocess, base_volume, base_error, base_ms, errors = SERVICES[service]
    service_seed = int.from_bytes(hashlib.sha256(service.encode()).digest()[:4], "little")
    rng = np.random.default_rng(np.random.SeedSequence([seed, service_seed]))
    n = len(slots)
    hour = slots.hour.to_numpy() + slots.minute.to_numpy() / 60
    weekday = slots.dayofweek.to_numpy()
    # More traffic midday/early evening; lighter overnight/weekends.
    daily = .12 + .88 * np.exp(-((hour - 13) / 5.4) ** 2) + .25 * np.exp(-((hour - 18) / 2.4) ** 2)
    weekly = np.where(weekday < 5, 1.0, .65)
    severity = incident_profile(slots, rng)
    volume = np.maximum(1, rng.poisson(base_volume * daily * weekly * (1 - .4 * severity)))
    failure_probability = np.clip(base_error + .012 * daily + severity, 0, .98)
    failures = rng.binomial(volume, failure_probability)
    failure_rate = np.round(100 * failures / volume, 4)
    avg = np.round(base_ms * rng.lognormal(0, .12, n) * (1 + .45 * daily + 4 * severity), 2)
    p95 = np.round(avg * rng.uniform(1.25, 2.1, n), 2)
    error = np.where(failures > 0, rng.choice(errors, n), None)
    ingested_at = slots + pd.to_timedelta(300 + rng.integers(1, 61, n), unit="s")

    df = pd.DataFrame({
        "event_id": [stable_event_id(service, slot) for slot in slots],
        "slot_date": slots.date,
        "slot_bucket_ts": slots,
        "timeslot_fmt": slots.strftime("%d-%y, %H:%M"),
        "interval_minutes": 5,
        "service_name": service,
        "channel": channel,
        "product": product,
        "process_name": process,
        "sub_process": subprocess,
        "total_cases": volume,
        "failures": failures,
        "failure_rate_pct": failure_rate,
        "avg_trt_ms": avg,
        "p95_trt_ms": p95,
        "top_error_code": error,
        "ingested_at": ingested_at,
    })

    # Allocate failure-related counts without exceeding the slot failures.
    a = rng.binomial(failures, .30)
    b = rng.binomial(failures - a, .35)
    c = rng.binomial(failures - a - b, .35)
    def pick(values):
        return rng.choice(values, n)
    def score(mean, spread):
        return np.round(np.clip(rng.normal(mean, spread, n) - .12 * severity, 0, 1), 4)
    def positive(mean):
        return np.round(rng.lognormal(np.log(mean), .25, n), 2)

    if service == "kyc-wrapper":
        extra = dict(kyc_mode=pick(["EKYC", "VIDEO_KYC"]), vendor_code=pick(["VENDOR_A", "VENDOR_B"]),
                     auth_type=pick(["OTP", "BIOMETRIC"]), otp_timeout_cnt=a,
                     name_match_score=score(.94, .04), retry_count=rng.binomial(volume, .04),
                     http_status_mode=np.where(severity > .6, 503, 200),
                     error_category=np.where(failures > 0, np.where(severity > .25, "UPSTREAM", "VALIDATION"), None))
    elif service == "banking-wrapper":
        extra = dict(rail_type=pick(["NEFT", "IMPS", "UPI"]), bank_code=pick(["BANK_A", "BANK_B", "BANK_C"]),
                     switch_gateway=pick(["SWITCH_A", "SWITCH_B"]), cbs_downtime_flag=severity > .6,
                     account_closed_cnt=a, limit_exceeded_cnt=b,
                     p99_trt_ms=np.round(p95 * rng.uniform(1.05, 1.5, n), 2),
                     callback_delay_sec=np.round(positive(1.2) * (1 + severity * 4), 2), error_code_primary=error)
    elif service == "photo-match":
        extra = dict(model_version=pick(["face-v1", "face-v2"]), source_doc_type=pick(["ID_CARD", "PASSPORT"]),
                     avg_similarity_score=score(.91, .05), liveness_fail_cnt=a, low_quality_img_cnt=b,
                     gpu_queue_wait_ms=np.round(positive(55) * (1 + daily + 5 * severity), 2),
                     payload_size_kb=positive(240))
    elif service == "URBAN Gen AI API_OCR":
        extra = dict(doc_type=pick(["BANK_STATEMENT", "INVOICE", "ID_CARD"]), model_endpoint=pick(["ocr-a", "ocr-b"]),
                     avg_page_count=np.round(rng.uniform(1, 8, n), 2), password_protected_cnt=a,
                     schema_parse_fail_cnt=b, prompt_tokens_avg=positive(850), completion_tokens_avg=positive(230),
                     confidence_avg=score(.96, .025), region_tag=pick(["WEST", "NORTH", "SOUTH", "EAST"]))
    else:
        extra = dict(doc_type=pick(["ID_CARD", "FORM", "BANK_STATEMENT"]), language_code=pick(["hi", "mr", "en", "kn"]),
                     model_endpoint=pick(["ocr-field-a", "ocr-field-b"]), network_drop_cnt=a,
                     skew_rotation_fail_cnt=b, low_dpi_cnt=c,
                     fallback_to_manual_cnt=rng.binomial(failures, .25), confidence_avg=score(.90, .05),
                     tokens_total_avg=positive(1100), state_cluster=pick(["MH", "KA", "MP", "GJ"]))

    for name, values in extra.items():
        df[name] = values
    return df


def validate_clean(df: pd.DataFrame, service: str, slots: pd.DatetimeIndex) -> None:
    """Fail fast on violations of the baseline data contract."""
    assert list(df.columns) == SHARED_COLUMNS + TELEMETRY_COLUMNS[service]
    assert len(df) == len(slots)
    assert df["event_id"].is_unique
    assert df["service_name"].eq(service).all()
    assert pd.DatetimeIndex(df["slot_bucket_ts"]).equals(slots)
    required = set(SHARED_COLUMNS) - {"top_error_code"}
    assert not df[list(required)].isna().any().any()
    assert df["interval_minutes"].eq(5).all()
    assert df["slot_date"].eq(df["slot_bucket_ts"].dt.date).all()
    assert df["timeslot_fmt"].eq(df["slot_bucket_ts"].dt.strftime("%d-%y, %H:%M")).all()
    assert (df["total_cases"] > 0).all()
    assert ((df["failures"] >= 0) & (df["failures"] <= df["total_cases"])).all()
    assert np.allclose(df["failure_rate_pct"], 100 * df["failures"] / df["total_cases"], atol=.00005)
    assert ((df["avg_trt_ms"] >= 0) & (df["p95_trt_ms"] >= df["avg_trt_ms"])).all()
    assert df["ingested_at"].gt(df["slot_bucket_ts"]).all()
    assert df["top_error_code"].isna().eq(df["failures"].eq(0)).all()


def text_representation(df: pd.DataFrame) -> pd.DataFrame:
    """Use ISO-8601 offset strings for text files and Excel, not display labels."""
    result = df.copy()
    for name in TIME_COLUMNS:
        result[name] = result[name].map(lambda x: x.isoformat() if pd.notna(x) else None)
    result["slot_date"] = result["slot_date"].map(lambda x: x.isoformat() if pd.notna(x) else None)
    return result


def write_source(df: pd.DataFrame, path: Path) -> None:
    """Write the source format, preserving timezone meaning across formats."""
    ext = path.suffix.lower()
    if ext == ".parquet":
        df.to_parquet(path, engine="pyarrow", index=False, compression="snappy")
        return
    wire = text_representation(df)
    if ext == ".csv":
        wire.to_csv(path, index=False)
    elif ext == ".jsonl":
        wire.to_json(path, orient="records", lines=True, force_ascii=False, double_precision=10)
    elif ext == ".json":
        wire.to_json(path, orient="records", force_ascii=False, double_precision=10)
    elif ext == ".xlsx":
        book = Workbook(write_only=True)
        sheet = book.create_sheet("monitoring")
        sheet.append(list(wire.columns))
        for row in wire.itertuples(index=False, name=None):
            sheet.append(tuple(None if pd.isna(value) else value for value in row))
        book.save(path)
    else:
        raise ValueError(f"Unsupported source format: {path}")


def quality_examples(df: pd.DataFrame) -> pd.DataFrame:
    """Separate examples for later ingestion tests; never contaminate baseline.

    The first two rows are identical; the third has a required null key;
    the fourth has impossible failures; the fifth replays an old timestamp
    with later arrival; the sixth corrects an existing row with the same ID.
    A real unseen late-arrival test must withhold its baseline row first.
    """
    if len(df) < 5:
        raise ValueError("quality examples need at least 5 slots")
    rows = df.iloc[[0, 0, 1, 2, 3, 4]].copy().reset_index(drop=True)
    rows.loc[2, "service_name"] = None
    rows.loc[3, "failures"] = int(rows.loc[3, "total_cases"]) + 1
    rows.loc[4, "ingested_at"] = df["ingested_at"].max() + pd.Timedelta(hours=1)
    rows.loc[5, "failures"] = min(int(rows.loc[5, "failures"]) + 1, int(rows.loc[5, "total_cases"]))
    rows.loc[5, "failure_rate_pct"] = round(100 * rows.loc[5, "failures"] / rows.loc[5, "total_cases"], 4)
    if pd.isna(rows.loc[5, "top_error_code"]) and rows.loc[5, "failures"] > 0:
        rows.loc[5, "top_error_code"] = "CORRECTED_ERROR"
    rows.loc[5, "ingested_at"] = df["ingested_at"].max() + pd.Timedelta(hours=2)
    return rows


def generate_backfill(start: date, end: date, output_dir: Path, seed: int,
                      overwrite: bool = False, include_quality_examples: bool = False) -> dict:
    slots = make_slots(start, end)
    output_dir = output_dir.resolve()
    quality_dir = output_dir / "quality_samples"
    outputs = [output_dir / config[0] for config in SERVICES.values()]
    if include_quality_examples:
        outputs += [quality_dir / config[0] for config in SERVICES.values()]
    outputs.append(output_dir / "_backfill_manifest.json")
    existing = [str(path) for path in outputs if path.exists()]
    if existing and not overwrite:
        raise FileExistsError("Refusing to overwrite existing output. Use --overwrite intentionally. " + ", ".join(existing))
    output_dir.mkdir(parents=True, exist_ok=True)
    manifest = {
        "data_contract_version": "1.0", "synthetic": True, "timezone": TZ,
        "start_slot": slots[0].isoformat(), "end_slot": slots[-1].isoformat(),
        "interval_minutes": 5, "seed": seed, "rows_per_application": len(slots),
        "total_baseline_rows": len(slots) * len(SERVICES), "files": [],
    }
    # Write into a temporary directory. Publish only after all files succeed.
    # Each replace is atomic; the entire directory is not a transaction.
    with tempfile.TemporaryDirectory(prefix=".generating-", dir=output_dir) as tmp:
        staging = Path(tmp)
        for service, config in SERVICES.items():
            filename = config[0]
            df = generate_service(service, slots, seed)
            validate_clean(df, service, slots)
            dest = staging / filename
            write_source(df, dest)
            with dest.open("rb") as file:
                checksum = hashlib.file_digest(file, "sha256").hexdigest()
            entry = {
                "service_name": service, "filename": filename,
                "format": dest.suffix[1:], "rows": len(df),
                "size_bytes": dest.stat().st_size,
                "sha256": checksum,
                "columns": list(df.columns),
            }
            manifest["files"].append(entry)
            if include_quality_examples:
                (staging / "quality_samples").mkdir(exist_ok=True)
                write_source(quality_examples(df), staging / "quality_samples" / filename)
            print(f"{service}: {len(df):,} rows -> {filename}", flush=True)
        manifest["quality_examples"] = {
            "included": include_quality_examples,
            "folder": "quality_samples" if include_quality_examples else None,
            "rows_per_file": 6 if include_quality_examples else 0,
            "row_cases": ["original", "exact_duplicate", "null_service_name", "failures_gt_total",
                          "late_replay", "correction_same_event_id"],
        }
        (staging / "_backfill_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        for target in outputs:
            target.parent.mkdir(parents=True, exist_ok=True)
            (staging / target.relative_to(output_dir)).replace(target)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-date", type=date.fromisoformat, default=date(2026, 1, 1))
    parser.add_argument("--end-date", type=date.fromisoformat, default=date(2026, 12, 31))
    parser.add_argument("--output-dir", type=Path, default=ROOT / "data")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--quality-examples", action="store_true")
    args = parser.parse_args()
    if args.seed < 0:
        parser.error("--seed must be nonnegative")
    manifest = generate_backfill(args.start_date, args.end_date, args.output_dir,
                                 args.seed, args.overwrite, args.quality_examples)
    print(f"Completed: {manifest['total_baseline_rows']:,} clean baseline rows.")


if __name__ == "__main__":
    main()
