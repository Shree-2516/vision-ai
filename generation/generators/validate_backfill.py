"""Read each generated file back from disk, normalize locally for the test,
and check the manifest, counts, time slots, IDs and baseline business rules.
This is only a validator; it does not change or ingest the landing files.
"""
import argparse
import hashlib
import json
from pathlib import Path

import pandas as pd

from .backfill_generator import (
    ROOT,
    SERVICES,
    TZ,
    make_slots,
    stable_event_id,
    validate_clean,
)

def read_source(path: Path) -> pd.DataFrame:
    if path.suffix == ".csv":
        result = pd.read_csv(path)
    elif path.suffix == ".jsonl":
        result = pd.read_json(path, lines=True, convert_dates=False)
    elif path.suffix == ".json":
        result = pd.read_json(path, convert_dates=False)
    elif path.suffix == ".parquet":
        result = pd.read_parquet(path)
    elif path.suffix == ".xlsx":
        result = pd.read_excel(path, sheet_name="monitoring", engine="openpyxl")
    else:
        raise ValueError(f"Unexpected format: {path}")
    for col in ("slot_bucket_ts", "ingested_at"):
        result[col] = pd.to_datetime(result[col], utc=True).dt.tz_convert(TZ)
    result["slot_date"] = pd.to_datetime(result["slot_date"]).dt.date
    return result


def verify(directory: Path) -> None:
    metadata = json.loads((directory / "_backfill_manifest.json").read_text(encoding="utf-8"))
    start = pd.Timestamp(metadata["start_slot"]).date()
    end = pd.Timestamp(metadata["end_slot"]).date()
    slots = make_slots(start, end)
    assert metadata["rows_per_application"] == len(slots)
    assert len(metadata["files"]) == len(SERVICES)
    assert metadata["total_baseline_rows"] == len(slots) * len(SERVICES)
    all_ids = set()
    for record in metadata["files"]:
        source = directory / record["filename"]
        service = record["service_name"]
        assert SERVICES[service][0] == source.name
        with source.open("rb") as file:
            assert hashlib.file_digest(file, "sha256").hexdigest() == record["sha256"]
        data = read_source(source)
        validate_clean(data, service, slots)
        assert record["rows"] == len(data)
        assert list(data.columns) == record["columns"]
        for index in [0, len(data) // 2, len(data) - 1]:
            assert data.iloc[index]["event_id"] == stable_event_id(service, slots[index])
        ids = set(data.event_id)
        assert not all_ids.intersection(ids)
        all_ids.update(ids)
        if metadata["quality_examples"]["included"]:
            fixtures = read_source(directory / "quality_samples" / source.name)
            assert len(fixtures) == 6
            assert fixtures.iloc[0].equals(fixtures.iloc[1])
            assert pd.isna(fixtures.iloc[2]["service_name"])
            assert fixtures.iloc[3]["failures"] > fixtures.iloc[3]["total_cases"]
            assert fixtures.iloc[4]["ingested_at"] > data["ingested_at"].max()
            assert fixtures.iloc[5]["event_id"] == data.iloc[4]["event_id"]
            assert fixtures.iloc[5]["ingested_at"] > data.iloc[4]["ingested_at"]
        print(f"PASS {source.name}: {len(data):,} rows; schema, timestamps, IDs, metrics, checksum", flush=True)
    assert len(all_ids) == metadata["total_baseline_rows"]
    print(f"PASS: {len(all_ids):,} unique baseline events across all 5 files.", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data")
    verify(parser.parse_args().data_dir)
