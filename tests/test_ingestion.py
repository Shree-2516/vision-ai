"""Offline integration tests for discovery, parsing, common Parquet and lineage."""
from dataclasses import replace
from datetime import date
from pathlib import Path
import json
import tempfile
import unittest
import uuid

import pyarrow.parquet as pq

from generation.generators.backfill_generator import generate_backfill, SHARED_COLUMNS
from generation.generators.live_stream_generator import run, generate_quality_demo, parse_slot
from ingestion.discovery import backfill_sources, live_sources, checksum, SourceFile
from ingestion.normalization import stage_file, stage_location, STAGING_SCHEMA
from ingestion.bronze_loader import bronze_tuple, BRONZE_COLUMNS


class IngestionTests(unittest.TestCase):
    def test_all_five_formats_and_semantic_types(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            generate_backfill(date(2026,1,1), date(2026,1,1), root/"data", 42)
            sources, _ = backfill_sources(root)
            self.assertEqual(len(sources), 5)
            for source in sources:
                stage = stage_file(root, source)
                self.assertEqual((stage.rows_read, stage.rows_bronze, stage.rows_quarantined), (288,288,0))
                self.assertTrue(pq.read_schema(stage.parquet).equals(STAGING_SCHEMA))
                data = pq.read_table(stage.parquet)
                self.assertEqual(data.num_rows, 288)
                first = data.to_pylist()[0]
                self.assertEqual(first["source_path"], source.source_path)
                self.assertEqual(first["source_row_number"], 1)
                self.assertEqual(first["slot_bucket_ts"].isoformat(), "2025-12-31T18:30:00+00:00")
                self.assertEqual(data["source_row_number"].to_pylist(), list(range(1,289)))
                row = bronze_tuple(first, 123, lambda value:value)
                self.assertEqual(len(row), len(BRONZE_COLUMNS))
                self.assertIsInstance(row[2], uuid.UUID)
                if source.service_name == "banking-wrapper":
                    self.assertIsInstance(json.loads(first["telemetry_json"])["cbs_downtime_flag"], bool)
                self.assertEqual(stage_file(root, source).parquet, stage.parquet)

    def make_corrupt_source(self, root):
        path = root / "data" / "kyc-wrapper.jsonl"
        path.parent.mkdir(parents=True)
        base = {name: None for name in SHARED_COLUMNS}
        base.update(event_id=str(uuid.uuid4()), slot_date="2027-01-01",
                    slot_bucket_ts="2027-01-01T00:00:00+05:30",
                    ingested_at="2027-01-01T00:06:00+05:30", service_name="kyc-wrapper",
                    total_cases=100, failures=5, interval_minutes=5,
                    failure_rate_pct=5, avg_trt_ms=500, p95_trt_ms=900,
                    otp_timeout_cnt=2)
        broken = dict(base, event_id="not-a-uuid")
        invalid = dict(base, failures=101)
        naive = dict(base, slot_bucket_ts="2027-01-01T00:00:00")
        path.write_text("\n".join([json.dumps(base), json.dumps(broken),
                                   "{not valid json}", json.dumps(invalid), json.dumps(naive)]) + "\n",
                        encoding="utf-8")
        return SourceFile(path, "data/kyc-wrapper.jsonl", checksum(path), path.stat().st_size, 5,
                          "kyc-wrapper", "jsonl", "backfill", "historical", "fixture", tuple(base))

    def test_parse_quarantine_and_business_invalid_retained(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = self.make_corrupt_source(root)
            result = stage_file(root, source)
            self.assertEqual((result.rows_read,result.rows_bronze,result.rows_quarantined),(5,2,3))
            good = pq.read_table(result.parquet).to_pylist()
            self.assertEqual([r["source_row_number"] for r in good],[1,4])
            self.assertEqual(good[1]["failures"],101)  # Silver will reject
            bad = [json.loads(line) for line in result.rejects.read_text().splitlines()]
            self.assertEqual([r["source_row_number"] for r in bad],[2,3,5])
            self.assertEqual([r["reason_codes"][0] for r in bad],
                             ["TYPE_CAST_ERROR","PARSE_ERROR","TYPE_CAST_ERROR"])

    def test_count_and_checksum_fail_without_publishing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = self.make_corrupt_source(root)
            with self.assertRaises(ValueError):
                stage_file(root, replace(source, expected_rows=6))
            self.assertFalse(stage_location(root,source).exists())
            with self.assertRaises(ValueError):
                stage_file(root, replace(source, sha256="0"*64))
            self.assertFalse(stage_location(root,source).exists())

    def test_corrupt_staging_is_detected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = self.make_corrupt_source(root)
            result = stage_file(root,source)
            with result.parquet.open("ab") as handle:
                handle.write(b"tamper")
            with self.assertRaises(ValueError):
                stage_file(root,source)

    def test_live_discovery_and_quality_demo(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            generate_backfill(date(2026,12,31), date(2026,12,31), root/"data", 42)
            _, cutoff = backfill_sources(root)
            run("simulation",root/"data/live",simulation_seconds=0,max_batches=3)
            (root/"data/live/simulation/.pending-crash").mkdir()
            files = live_sources(root, cutoff=cutoff)
            self.assertEqual(len(files),15)
            self.assertEqual(sum(stage_file(root,s).rows_bronze for s in files),15)
            # Test artifacts remain outside canonical discovery.
            generate_quality_demo(root/"data/live_smoke_test", parse_slot("2027-01-01 00:00"),42)
            quality = live_sources(root,"data/live_smoke_test","quality_demo")
            results = [stage_file(root,s) for s in quality]
            self.assertEqual(sum(r.rows_bronze for r in results),22)
            self.assertEqual(sum(r.rows_quarantined for r in results),0)
            self.assertEqual(len(live_sources(root,cutoff=cutoff)),15)

    def test_overlap_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            generate_backfill(date(2026,12,31),date(2026,12,31),root/"data",42)
            _, cutoff = backfill_sources(root)
            run("simulation", root/"data/live",start_slot=parse_slot("2026-12-31 23:55"),simulation_seconds=0,max_batches=1)
            with self.assertRaises(ValueError):
                live_sources(root,cutoff=cutoff)


if __name__ == "__main__":
    unittest.main()
