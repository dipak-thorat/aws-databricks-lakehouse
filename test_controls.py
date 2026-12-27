"""Regression scenarios for the release controls."""
import sqlite3
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent

from incremental import patch_report, validate_rescue


class Controls(unittest.TestCase):
    def test_incremental_vs_full(self):
        from pipeline import setup, ingest
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        setup(db)
        def snapshot():
            return {row[0]: tuple(row[1:]) for row in db.execute(
                "SELECT transaction_id,customer_id,business_date,currency,status,kind,amount FROM silver")}
        ingest(db, ROOT / "data/full.csv")
        old = snapshot()
        report, _ = patch_report({}, old, {})
        ingest(db, ROOT / "data/changes.csv")
        new = snapshot()
        updated, groups = patch_report(old, new, report)
        self.assertEqual(len(groups), 1)
        self.assertEqual(updated, {r[:3]: r[3:] for r in db.execute("SELECT * FROM gold")})
        self.assertEqual(patch_report(old, new, updated)[0], updated)

    def test_move_and_remove(self):
        before = {1: ("C", "day", "USD", "SUCCESS", "DEBIT", 100)}
        after = {1: ("C", "day", "INR", "SUCCESS", "DEBIT", 500)}
        initial = patch_report({}, before, {})[0]
        new, dirty = patch_report(before, after, initial)
        self.assertEqual(len(dirty), 2)
        self.assertEqual(new, {("C", "day", "INR"): (1, 500)})
        self.assertEqual(patch_report(after, {}, new)[0], {})

    def test_stop_on_drift(self):
        with self.assertRaisesRegex(ValueError, "schema drift"):
            validate_rescue(["_rescued_data"], True)
        validate_rescue(["_rescued_data"], False)

if __name__ == "__main__":
    unittest.main(verbosity=2)
