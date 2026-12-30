"""Discover only manifest-declared, committed source files (never loose test files)."""
from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
import hashlib
import json
import re

from generation.generators.backfill_generator import SERVICES, SHARED_COLUMNS, TELEMETRY_COLUMNS

ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class SourceFile:
    path: Path
    source_path: str
    sha256: str
    size_bytes: int
    expected_rows: int
    service_name: str
    source_format: str
    source_kind: str
    stream_mode: str
    batch_id: str
    columns: tuple[str, ...]

    def identity(self):
        return (self.sha256, self.source_format, self.source_kind, self.stream_mode,
                self.batch_id, self.service_name, self.size_bytes, self.expected_rows)


def checksum(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def inside_root(root: Path, path: Path) -> Path:
    path = path.resolve()
    if not path.is_relative_to(root.resolve()):
        raise ValueError(f"Source escapes project root: {path}")
    return path


def read_manifest(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    if (data.get("data_contract_version") != "1.0" or data.get("synthetic") is not True
            or data.get("timezone") != "Asia/Kolkata" or data.get("interval_minutes") != 5):
        raise ValueError(f"Unsupported source data contract: {path}")
    return data


def files_from_manifest(root: Path, folder: Path, manifest: dict, kind: str,
                        mode: str, batch_id: str) -> list[SourceFile]:
    result, seen = [], set()
    for entry in manifest["files"]:
        service = entry["service_name"]
        if service not in SERVICES or service in seen:
            raise ValueError(f"Unexpected or repeated service in {folder}: {service}")
        seen.add(service)
        name = SERVICES[service][0]
        columns = tuple(SHARED_COLUMNS + TELEMETRY_COLUMNS[service])
        if entry["filename"] != name or entry["format"] != Path(name).suffix[1:]:
            raise ValueError(f"Unexpected source filename or format in {folder}: {entry}")
        if tuple(entry["columns"]) != columns:
            raise ValueError(f"Schema mismatch in manifest: {folder / name}")
        digest = entry["sha256"]
        size, count = entry["size_bytes"], entry["rows"]
        if (not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
                or type(size) is not int or size < 0 or type(count) is not int or count < 0):
            raise ValueError(f"Invalid manifest counts or checksum: {folder / name}")
        path = inside_root(root, folder / name)
        result.append(SourceFile(path, path.relative_to(root.resolve()).as_posix(),
                                 digest, size, count, service, entry["format"],
                                 kind, mode, batch_id, columns))
    if mode != "quality_demo" and seen != set(SERVICES):
        raise ValueError(f"Incomplete manifest: {folder}")
    return result


def parse_instant(value: str) -> datetime:
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError("Manifest timestamps must include an offset")
    return dt


def backfill_sources(root: Path = ROOT) -> tuple[list[SourceFile], datetime]:
    folder = inside_root(root, root / "data")
    manifest = read_manifest(folder / "_backfill_manifest.json")
    start, end = parse_instant(manifest["start_slot"]), parse_instant(manifest["end_slot"])
    elapsed = (end - start).total_seconds()
    if elapsed < 0 or elapsed % 300 != 0:
        raise ValueError("Invalid backfill interval")
    count = int(elapsed // 300) + 1
    batch_id = f"backfill_{start:%Y%m%d}_{end:%Y%m%d}"
    sources = files_from_manifest(root, folder, manifest, "backfill", "historical", batch_id)
    if (manifest["rows_per_application"] != count or any(s.expected_rows != count for s in sources)
            or manifest["total_baseline_rows"] != count * len(SERVICES)):
        raise ValueError("Backfill manifest row counts do not reconcile")
    return sources, end


def live_sources(root: Path = ROOT, live_dir: str = "data/live", mode: str = "simulation",
                 cutoff: datetime | None = None) -> list[SourceFile]:
    if mode not in {"simulation", "realtime", "quality_demo"}:
        raise ValueError("Unsupported live mode")
    folder = inside_root(root, root / live_dir / mode)
    result = []
    if not folder.exists():
        return result
    for batch in sorted(folder.glob("slot_*")):
        if not batch.is_dir():
            raise ValueError(f"Unexpected committed batch path: {batch}")
        manifest = read_manifest(batch / "_batch_manifest.json")
        slot = parse_instant(manifest["batch_slot_ts"])
        if (manifest["batch_id"] != batch.name or manifest["mode"] != mode
                or batch.name != "slot_" + slot.strftime("%Y%m%d_%H%M")
                or slot.utcoffset().total_seconds() != 19800 or slot.minute % 5
                or slot.second or slot.microsecond):
            raise ValueError(f"Invalid live batch metadata: {batch}")
        if mode == "simulation" and cutoff is not None and slot <= cutoff:
            raise ValueError(f"Simulation batch overlaps historical range: {batch}")
        sources = files_from_manifest(root, batch, manifest, "live", mode, batch.name)
        if mode != "quality_demo" and any(s.expected_rows != 1 for s in sources):
            raise ValueError(f"Normal live batch must have one row per service: {batch}")
        if sum(s.expected_rows for s in sources) != manifest["total_rows"]:
            raise ValueError(f"Live manifest row counts do not reconcile: {batch}")
        result.extend(sources)
    return result


def verify_source(source: SourceFile) -> None:
    if not source.path.is_file():
        raise FileNotFoundError(f"Missing source: {source.source_path}")
    if source.path.stat().st_size != source.size_bytes:
        raise ValueError(f"Source size mismatch: {source.source_path}")
    if checksum(source.path) != source.sha256:
        raise ValueError(f"Source checksum mismatch: {source.source_path}")
