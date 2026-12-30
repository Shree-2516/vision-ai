"""Small deterministic checks. Run: python -m unittest discover -s tests -v"""
from datetime import date
from pathlib import Path
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from generation.generators.backfill_generator import (
    generate_backfill,
    generate_service,
    make_slots,
)
from generation.generators.validate_backfill import verify


class BackfillTests(unittest.TestCase):
    def test_full_year_slot_count_and_bounds(self):
        slots = make_slots(date(2026, 1, 1), date(2026, 12, 31))
        self.assertEqual(len(slots), 105120)
        self.assertEqual(slots[0].isoformat(), "2026-01-01T00:00:00+05:30")
        self.assertEqual(slots[-1].isoformat(), "2026-12-31T23:55:00+05:30")

    def test_seed_reproducibility(self):
        slots = make_slots(date(2026, 1, 1), date(2026, 1, 1))
        first = generate_service("kyc-wrapper", slots, 42)
        second = generate_service("kyc-wrapper", slots, 42)
        self.assertTrue(first.equals(second))

    def test_roundtrip_and_no_overwrite(self):
        day = date(2026, 1, 1)
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            result = generate_backfill(
                day, day, folder, 42, include_quality_examples=True
            )
            self.assertEqual(result["total_baseline_rows"], 1440)
            verify(folder)
            with self.assertRaises(FileExistsError):
                generate_backfill(day, day, folder, 42)

    def test_reversed_date_range(self):
        with self.assertRaises(ValueError):
            make_slots(date(2026, 2, 1), date(2026, 1, 1))


if __name__ == "__main__":
    unittest.main()
