"""Run from project root: python -m unittest discover -s tests -p "test_live_stream.py" -v"""
from pathlib import Path
import tempfile
import unittest

import pandas as pd
import pyarrow.parquet as pq

from generation.generators.live_stream_generator import (
    SLOT, parse_slot, latest_closed_slot, live_row, run, generate_quality_demo, completed_batches,
)
from generation.generators.validate_live import verify_normal, verify_quality_demo, read_batch


class FakeClock:
    def __init__(self, start):
        self.now = pd.Timestamp(start, tz="Asia/Kolkata")
        self.slept = 0.0

    def read(self):
        return self.now

    def sleep(self, seconds):
        self.slept += seconds
        self.now += pd.Timedelta(seconds=seconds)


class LiveStreamTests(unittest.TestCase):
    def test_closed_slot_and_ist(self):
        self.assertEqual(latest_closed_slot(pd.Timestamp("2027-01-01 10:07", tz="Asia/Kolkata")),
                         parse_slot("2027-01-01 10:00"))
        self.assertEqual(parse_slot("2026-12-31T18:30:00Z"), parse_slot("2027-01-01 00:00"))
        with self.assertRaises(ValueError):
            parse_slot("2027-01-01 10:02")

    def test_simulation_and_resume(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertEqual(run("simulation", root, simulation_seconds=0, max_batches=3), 3)
            self.assertEqual(verify_normal(root, "simulation"), 15)
            first = root / "simulation" / "slot_20270101_0000"
            original = (first / "kyc-wrapper.jsonl").read_bytes()
            # An interrupted staging folder must not count as committed.
            (root / "simulation" / ".pending-crash").mkdir()
            self.assertEqual(run("simulation", root, simulation_seconds=0, max_batches=2), 2)
            self.assertEqual(verify_normal(root, "simulation"), 25)
            self.assertEqual(original, (first / "kyc-wrapper.jsonl").read_bytes())
            with self.assertRaises(ValueError):
                run("simulation", root, seed=43, simulation_seconds=0, max_batches=1)

    def test_realtime_clock_boundary_and_catchup(self):
        fake = FakeClock("2027-01-01 10:07")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertEqual(run("realtime", root, max_batches=2, clock=fake.read, sleeper=fake.sleep), 2)
            self.assertEqual(fake.slept, 180.0)
            mode_dir = root / "realtime"
            slots = completed_batches(mode_dir, "realtime", 42)
            self.assertEqual(slots, [parse_slot("2027-01-01 10:00"), parse_slot("2027-01-01 10:05")])
            self.assertEqual(verify_normal(root, "realtime"), 10)
            _, frames = read_batch(mode_dir / "slot_20270101_1005", "realtime")
            self.assertEqual(frames["kyc-wrapper"].iloc[0]["ingested_at"], parse_slot("2027-01-01 10:10"))
            # After downtime, resume the missed closed slots, not the current open slot.
            fake.now += pd.Timedelta(minutes=15)
            self.assertEqual(run("realtime", root, max_batches=3, clock=fake.read, sleeper=fake.sleep), 3)
            self.assertEqual(verify_normal(root, "realtime"), 25)

    def test_live_row_is_reproducible(self):
        slot = parse_slot("2027-01-01 00:00")
        first = live_row("photo-match", slot, 42)
        again = live_row("photo-match", slot, 42)
        self.assertTrue(first.equals(again))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            run("simulation", root, simulation_seconds=0, max_batches=1)
            schema = pq.read_schema(root / "simulation" / "slot_20270101_0000" / "photo-match.parquet")
            self.assertIn(str(schema.field("top_error_code").type), ("string", "large_string"))
            self.assertIsNotNone(schema.field("slot_bucket_ts").type.tz)

    def test_true_late_and_corrected_event(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            generate_quality_demo(root, parse_slot("2027-01-01 00:00"), 42)
            self.assertEqual(verify_quality_demo(root), 22)
            with self.assertRaises(FileExistsError):
                generate_quality_demo(root, parse_slot("2027-01-01 00:00"), 42)


if __name__ == "__main__":
    unittest.main()
