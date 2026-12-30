"""Validate committed Stage 1.2 live batches and the optional isolated QA demo."""
from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

if __package__:
    from .backfill_generator import ROOT, TZ, SERVICES, SHARED_COLUMNS, TELEMETRY_COLUMNS, stable_event_id, validate_clean
    from .live_stream_generator import CONTRACT, SLOT, parse_slot, read_manifest, sha256, completed_batches
else:
    from backfill_generator import ROOT, TZ, SERVICES, SHARED_COLUMNS, TELEMETRY_COLUMNS, stable_event_id, validate_clean
    from live_stream_generator import CONTRACT, SLOT, parse_slot, read_manifest, sha256, completed_batches


def read_source(path: Path) -> pd.DataFrame:
    ext = path.suffix
    if ext == ".jsonl":
        data = pd.read_json(path, lines=True, convert_dates=False)
    elif ext == ".csv":
        data = pd.read_csv(path)
    elif ext == ".parquet":
        data = pd.read_parquet(path)
    elif ext == ".json":
        data = pd.read_json(path, convert_dates=False)
    elif ext == ".xlsx":
        data = pd.read_excel(path, sheet_name="monitoring", engine="openpyxl")
    else:
        raise ValueError(f"Unknown source format: {path}")
    for column in ("slot_bucket_ts", "ingested_at"):
        data[column] = pd.to_datetime(data[column], utc=True, format="mixed").dt.tz_convert(TZ)
    data["slot_date"] = pd.to_datetime(data["slot_date"]).dt.date
    return data


def read_batch(directory: Path, expected_mode: str) -> tuple[dict, dict[str, pd.DataFrame]]:
    manifest = read_manifest(directory)
    assert manifest["mode"] == expected_mode
    assert manifest["data_contract_version"] == CONTRACT
    assert manifest["timezone"] == TZ
    assert manifest["interval_minutes"] == 5
    frames = {}
    for entry in manifest["files"]:
        service = entry["service_name"]
        assert service not in frames
        assert SERVICES[service][0] == entry["filename"]
        path = directory / entry["filename"]
        assert path.stat().st_size == entry["size_bytes"]
        assert sha256(path) == entry["sha256"]
        data = read_source(path)
        assert len(data) == entry["rows"]
        assert list(data.columns) == entry["columns"] == SHARED_COLUMNS + TELEMETRY_COLUMNS[service]
        frames[service] = data
    assert sum(map(len, frames.values())) == manifest["total_rows"]
    return manifest, frames


def verify_normal(output_dir: Path, mode: str, quiet: bool = False) -> int:
    mode_dir = output_dir / mode
    directories = sorted(mode_dir.glob("slot_*"))
    if not directories:
        raise ValueError(f"No committed batches found in {mode_dir}")
    first = read_manifest(directories[0])
    completed_batches(mode_dir, mode, first["seed"])
    ids = set()
    for directory in directories:
        manifest, frames = read_batch(directory, mode)
        slot = parse_slot(manifest["batch_slot_ts"])
        assert set(frames) == set(SERVICES)
        assert manifest["total_rows"] == 5
        for service, frame in frames.items():
            validate_clean(frame, service, pd.DatetimeIndex([slot]))
            assert frame["ingested_at"].ge(slot + SLOT).all()
            event_id = frame.iloc[0]["event_id"]
            assert event_id == stable_event_id(service, slot)
            assert event_id not in ids
            ids.add(event_id)
        if not quiet:
            print(f"PASS {directory.name}: 5 source files, 5 valid events", flush=True)
    assert len(ids) == 5 * len(directories)
    print(f"PASS: {len(directories)} committed batches, {len(ids)} unique events.", flush=True)
    return len(ids)


def verify_quality_demo(output_dir: Path) -> int:
    paths = sorted((output_dir / "quality_demo").glob("slot_*"))
    assert len(paths) == 4, "Quality demo requires exactly four batches"
    batches = [read_batch(p, "quality_demo") for p in paths]
    slots = [parse_slot(item[0]["batch_slot_ts"]) for item in batches]
    assert all(b - a == SLOT for a, b in zip(slots, slots[1:]))
    counts = [item[0]["total_rows"] for item in batches]
    assert counts == [4, 6, 6, 6]
    first, second, third, fourth = [item[1] for item in batches]
    assert set(first) == set(SERVICES) - {"kyc-wrapper"}
    assert all(set(batch) == set(SERVICES) for batch in [second, third, fourth])
    bank = second["banking-wrapper"]
    assert bank.iloc[0].equals(bank.iloc[1])
    photo = second["photo-match"]
    assert photo.iloc[0]["failures"] > photo.iloc[0]["total_cases"]
    assert third["RURAL Gen AI API_OCR"]["service_name"].isna().all()
    late = third["kyc-wrapper"].iloc[1]
    newer = second["kyc-wrapper"].iloc[0]
    corrected = fourth["kyc-wrapper"].iloc[1]
    assert late["slot_bucket_ts"] == slots[0] < newer["slot_bucket_ts"]
    assert late["ingested_at"] > newer["ingested_at"]
    assert late["event_id"] == stable_event_id("kyc-wrapper", slots[0])
    assert late["event_id"] == corrected["event_id"]
    assert corrected["ingested_at"] > late["ingested_at"]
    assert corrected["failures"] != late["failures"]
    print("PASS quality demo: duplicate, invalid count, required null, "
          "unseen late event and correction present (22 rows).", flush=True)
    return sum(counts)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["simulation", "realtime", "quality-demo"], default="simulation")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "data" / "live")
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args()
    if args.mode == "quality-demo":
        verify_quality_demo(args.output_dir)
    else:
        verify_normal(args.output_dir, args.mode, args.quiet)
