"""Vision AI: file-based live micro-batches, using the Stage 1.1 data contract.

From the vision-ai project root:
    python -m generation.generators.live_stream_generator --mode simulation --max-batches 3
    python -m generation.generators.live_stream_generator --mode realtime --max-batches 1
"""
from __future__ import annotations

import argparse
from datetime import date, timedelta
from functools import lru_cache
import hashlib
import json
import math
from pathlib import Path
import tempfile
import time

import pandas as pd

# Supports both python -m generation.generators.live_stream_generator
# and python generation/generators/live_stream_generator.py.
if __package__:
    from .backfill_generator import (
        ROOT, TZ, SERVICES, generate_service, make_slots, validate_clean, write_source,
    )
else:
    from backfill_generator import (
        ROOT, TZ, SERVICES, generate_service, make_slots, validate_clean, write_source,
    )

SLOT = pd.Timedelta(minutes=5)
DEFAULT_SIM_START = "2027-01-01 00:00"
CONTRACT = "1.0"
MANIFEST = "_batch_manifest.json"
BLOCK_DAYS = 14


def now_ist() -> pd.Timestamp:
    return pd.Timestamp.now(tz=TZ)


def parse_slot(value: str | pd.Timestamp) -> pd.Timestamp:
    """Naive input is IST; offset-aware input is converted to IST."""
    slot = pd.Timestamp(value)
    if pd.isna(slot):
        raise ValueError("Invalid timestamp")
    slot = slot.tz_localize(TZ) if slot.tzinfo is None else slot.tz_convert(TZ)
    if slot != slot.floor("5min"):
        raise ValueError("Start slot must be exactly on a 5-minute boundary")
    return slot


def latest_closed_slot(now: pd.Timestamp) -> pd.Timestamp:
    """At 10:07, the latest fully completed slot starts at 10:00."""
    if now.tzinfo is None:
        raise ValueError("Clock must return a timezone-aware timestamp")
    return now.tz_convert(TZ).floor("5min") - SLOT


def batch_id(slot: pd.Timestamp) -> str:
    return "slot_" + parse_slot(slot).strftime("%Y%m%d_%H%M")


@lru_cache(maxsize=10)
def block_data(service: str, first_day: date, seed: int) -> pd.DataFrame:
    """Reuse the historical model over 14-day blocks, not independent single
    records. This preserves correlated incident windows and traffic patterns.
    Deterministic block boundaries make a restarted generator reproducible.
    """
    slots = make_slots(first_day, first_day + timedelta(days=BLOCK_DAYS - 1))
    block_seed = seed * 1_000_003 + first_day.toordinal()
    return generate_service(service, slots, block_seed)


def live_row(service: str, slot: pd.Timestamp, seed: int,
             received_at: pd.Timestamp | None = None) -> pd.DataFrame:
    slot = parse_slot(slot)
    day_number = slot.date().toordinal()
    first_day = date.fromordinal(day_number - (day_number % BLOCK_DAYS))
    block = block_data(service, first_day, seed)
    first_slot = pd.Timestamp(first_day, tz=TZ)
    index = int((slot - first_slot) // SLOT)
    row = block.iloc[[index]].copy().reset_index(drop=True)
    if received_at is not None:
        if received_at.tzinfo is None:
            raise ValueError("received_at must be timezone aware")
        received_at = received_at.tz_convert(TZ)
        if received_at < slot + SLOT:
            raise ValueError("A live slot cannot arrive before it closes")
        row["ingested_at"] = received_at
    # Preserve the Parquet string type even if the single error-code value is null.
    row["top_error_code"] = row["top_error_code"].astype("string")
    validate_clean(row, service, pd.DatetimeIndex([slot]))
    return row


def sha256(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def read_manifest(directory: Path) -> dict:
    manifest = json.loads((directory / MANIFEST).read_text(encoding="utf-8"))
    if manifest["batch_id"] != directory.name:
        raise ValueError(f"Invalid batch identity: {directory}")
    if batch_id(parse_slot(manifest["batch_slot_ts"])) != directory.name:
        raise ValueError(f"Batch timestamp mismatch: {directory}")
    return manifest


def completed_batches(mode_dir: Path, mode: str, seed: int) -> list[pd.Timestamp]:
    """Discover committed batch directories. Hidden temporary directories are ignored."""
    slots = []
    if not mode_dir.exists():
        return slots
    for directory in sorted(mode_dir.glob("slot_*")):
        if not directory.is_dir():
            raise ValueError(f"Unexpected batch path: {directory}")
        manifest = read_manifest(directory)
        if manifest["mode"] != mode or manifest["seed"] != seed:
            raise ValueError("Existing batch mode/seed differs. Use a new output folder.")
        if manifest["data_contract_version"] != CONTRACT:
            raise ValueError(f"Unexpected contract version: {directory}")
        expected_names = {config[0] for config in SERVICES.values()}
        actual_names = [entry["filename"] for entry in manifest["files"]]
        if len(actual_names) != len(expected_names) or set(actual_names) != expected_names:
            raise ValueError(f"Incomplete batch manifest: {directory}")
        for file in manifest["files"]:
            path = directory / file["filename"]
            if not path.is_file() or path.stat().st_size != file["size_bytes"]:
                raise ValueError(f"Missing or truncated committed file: {path}")
        slots.append(parse_slot(manifest["batch_slot_ts"]))
    if any(b - a != SLOT for a, b in zip(slots, slots[1:])):
        raise ValueError("Gap in committed batches. Inspect the landing zone before resuming.")
    return slots


def publish_batch(
    mode_dir: Path, mode: str, slot: pd.Timestamp, seed: int,
    frames: dict[str, pd.DataFrame], expected_cases: list[str] | None = None,
) -> Path:
    """Publish five source files (or a labelled QA batch) atomically as a directory.

    Files and manifest are prepared in a hidden temporary directory on the
    same filesystem. Consumers scan only final slot_* directories.
    One writer per output mode is assumed.
    """
    mode_dir.mkdir(parents=True, exist_ok=True)
    name = batch_id(slot)
    final = mode_dir / name
    if final.exists():
        raise FileExistsError(f"Committed batch already exists: {final}")
    if mode != "quality_demo" and set(frames) != set(SERVICES):
        raise ValueError("Normal batches require all five services")
    manifest = {
        "batch_id": name,
        "data_contract_version": CONTRACT,
        "synthetic": True,
        "mode": mode,
        "batch_slot_ts": slot.isoformat(),
        "timezone": TZ,
        "interval_minutes": 5,
        "seed": seed,
        "expected_cases": expected_cases or [],
        "files": [],
    }
    with tempfile.TemporaryDirectory(prefix=".pending-", dir=mode_dir) as tmp:
        staging = Path(tmp)
        for service, frame in frames.items():
            filename = SERVICES[service][0]
            if mode != "quality_demo":
                validate_clean(frame, service, pd.DatetimeIndex([slot]))
            path = staging / filename
            write_source(frame, path)
            manifest["files"].append({
                "service_name": service,
                "filename": filename,
                "format": path.suffix[1:],
                "rows": len(frame),
                "size_bytes": path.stat().st_size,
                "sha256": sha256(path),
                "columns": list(frame.columns),
            })
        manifest["total_rows"] = sum(item["rows"] for item in manifest["files"])
        # This is wall-clock generation metadata, distinct from source ingested_at.
        manifest["published_at_utc"] = pd.Timestamp.now(tz="UTC").isoformat()
        (staging / MANIFEST).write_text(
            json.dumps(manifest, indent=2), encoding="utf-8"
        )
        # Atomic rename on the same filesystem; never mutate existing batches.
        staging.rename(final)
    return final


def run(
    mode: str,
    output_dir: Path,
    seed: int = 42,
    start_slot: pd.Timestamp | None = None,
    simulation_seconds: float = 2.0,
    max_batches: int | None = None,
    clock=now_ist,
    sleeper=time.sleep,
) -> int:
    """Run normal simulation or wall-clock mode. Injected clock/sleeper aid tests."""
    if mode not in {"simulation", "realtime"}:
        raise ValueError("mode must be simulation or realtime")
    if seed < 0 or not math.isfinite(simulation_seconds) or simulation_seconds < 0 or (max_batches is not None and max_batches < 1):
        raise ValueError("Invalid seed, simulation delay, or batch limit")
    if mode == "realtime" and start_slot is not None:
        raise ValueError("--start-slot is only supported in simulation")
    mode_dir = output_dir.resolve() / mode
    previous = completed_batches(mode_dir, mode, seed)
    if previous:
        if start_slot is not None:
            raise ValueError("Existing stream: omit --start-slot to resume, or use a fresh output directory.")
        slot = previous[-1] + SLOT
        print(f"Resuming after {previous[-1].isoformat()}", flush=True)
    elif mode == "simulation":
        slot = parse_slot(start_slot if start_slot is not None else DEFAULT_SIM_START)
    else:
        slot = latest_closed_slot(clock())

    if mode == "realtime" and slot < parse_slot(DEFAULT_SIM_START):
        print("WARNING: Real-time slots may overlap the synthetic 2026 historical backfill. "
              "Keep this mode isolated for testing.", flush=True)
    print(f"Mode: {mode}; output: {mode_dir}; first slot: {slot.isoformat()}", flush=True)
    count = 0
    try:
        while max_batches is None or count < max_batches:
            if mode == "realtime":
                close = slot + SLOT
                # Wait until a full five-minute interval has completed.
                while (seconds := (close - clock()).total_seconds()) > 0:
                    sleeper(min(seconds, 30.0))
                received = clock().tz_convert(TZ)
                if received < close:
                    continue  # Protect against a wall-clock adjustment.
            else:
                received = None  # Reuse synthetic source arrival time from Stage 1.1.
            frames = {service: live_row(service, slot, seed, received) for service in SERVICES}
            directory = publish_batch(mode_dir, mode, slot, seed, frames)
            count += 1
            print(f"[{count}] {slot.isoformat()} | 5 files | 5 rows | {directory.name}", flush=True)
            slot += SLOT
            if mode == "simulation" and (max_batches is None or count < max_batches):
                sleeper(simulation_seconds)
    except KeyboardInterrupt:
        print("\nStopped safely. Committed batches remain available; rerun to resume.", flush=True)
    return count


def generate_quality_demo(output_dir: Path, start_slot: pd.Timestamp, seed: int) -> None:
    """Four finite, isolated deliveries: duplicates, invalids, nulls, unseen
    late events, and a later revision. Never mix these with normal streams.
    """
    mode_dir = output_dir.resolve() / "quality_demo"
    if mode_dir.exists() and any(mode_dir.glob("slot_*")):
        raise FileExistsError("Quality demo already exists. Choose a new output directory.")
    start = parse_slot(start_slot)
    withheld = live_row("kyc-wrapper", start, seed)
    for index in range(4):
        slot = start + index * SLOT
        frames = {service: live_row(service, slot, seed) for service in SERVICES}
        cases = []
        if index == 0:
            del frames["kyc-wrapper"]
            cases = ["kyc_event_withheld"]
        elif index == 1:
            bank = frames["banking-wrapper"]
            frames["banking-wrapper"] = pd.concat([bank, bank], ignore_index=True)
            photo = frames["photo-match"]
            photo.loc[0, "failures"] = int(photo.loc[0, "total_cases"]) + 1
            cases = ["exact_banking_duplicate", "photo_failures_gt_total", "kyc_newer_slot_delivered"]
        elif index == 2:
            late = withheld.copy()
            late["ingested_at"] = slot + SLOT + pd.Timedelta(seconds=60)
            frames["kyc-wrapper"] = pd.concat([frames["kyc-wrapper"], late], ignore_index=True)
            frames["RURAL Gen AI API_OCR"].loc[0, "service_name"] = None
            cases = ["previously_unseen_late_kyc_event", "rural_null_service_name"]
        else:
            corrected = withheld.copy()
            total = int(corrected.loc[0, "total_cases"])
            old_failures = int(corrected.loc[0, "failures"])
            corrected.loc[0, "failures"] = old_failures + 1 if old_failures < total else old_failures - 1
            new_failures = int(corrected.loc[0, "failures"])
            corrected.loc[0, "failure_rate_pct"] = round(100 * new_failures / total, 4)
            if new_failures == 0:
                corrected.loc[0, "top_error_code"] = None
            elif pd.isna(corrected.loc[0, "top_error_code"]):
                corrected.loc[0, "top_error_code"] = "CORRECTED_ERROR"
            corrected["ingested_at"] = slot + SLOT + pd.Timedelta(seconds=60)
            frames["kyc-wrapper"] = pd.concat([frames["kyc-wrapper"], corrected], ignore_index=True)
            cases = ["corrected_kyc_event_same_id_newer_arrival"]
        path = publish_batch(mode_dir, "quality_demo", slot, seed, frames, cases)
        print(f"QA {path.name}: {', '.join(cases)}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["simulation", "realtime", "quality-demo"], default="simulation")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "data" / "live")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--start-slot", type=parse_slot, help="IST 5-minute boundary (new simulation/QA only)")
    parser.add_argument("--simulation-seconds", type=float, default=2.0, help="Seconds of pause between simulated batches")
    parser.add_argument("--max-batches", type=int, help="Limit for a normal test run; omit for continuous generation")
    args = parser.parse_args()
    if args.seed < 0 or not math.isfinite(args.simulation_seconds) or args.simulation_seconds < 0 or (args.max_batches is not None and args.max_batches < 1):
        parser.error("Invalid seed, simulation delay, or batch limit")
    if args.mode == "quality-demo":
        if args.max_batches is not None:
            parser.error("quality-demo always publishes four finite deliveries")
        generate_quality_demo(args.output_dir, args.start_slot or parse_slot(DEFAULT_SIM_START), args.seed)
    else:
        count = run(args.mode, args.output_dir, args.seed, args.start_slot,
                    args.simulation_seconds, args.max_batches)
        print(f"New batches committed during this run: {count}", flush=True)


if __name__ == "__main__":
    main()
