"""Contract, state transitions, and subprocess CLI regression tests."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import warehouse

BASE = Path(__file__).resolve().parent


def event(event_id, order_id="O106", version=1, **overrides):
    record = dict(event_id=event_id, order_id=order_id, version=version,
                  order_date="2027-01-06", status="paid", amount_cents=700)
    record.update(overrides)
    return record


class WarehouseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db_path = Path(self.temp.name) / "warehouse.db"
        self.db = warehouse.connect(self.db_path)
        self.addCleanup(self.db.close)

    def batch(self, *records):
        path = Path(self.temp.name) / "batch.jsonl"
        path.write_text("\n".join(json.dumps(record) for record in records) + "\n",
                        encoding="utf-8")
        return path

    def load_demo(self):
        warehouse.ingest(self.db, BASE / "data/batch_01.jsonl")
        return warehouse.ingest(self.db, BASE / "data/batch_02.jsonl")

    def snapshot(self):
        return {
            table: [tuple(r) for r in self.db.execute(f"SELECT * FROM {table} ORDER BY 1")]
            for table in ("bronze_events", "silver_orders", "gold_daily")
        }

    def test_initial_batch(self):
        self.assertEqual(warehouse.ingest(self.db, BASE / "data/batch_01.jsonl"), {
            "new_events": 4, "replayed_events": 0, "updated_orders": 4, "rebuilt_dates": 3,
        })
        self.assertEqual(warehouse.report(self.db)["gold_daily"], [
            dict(order_date="2027-01-03", total_orders=2, paid_orders=2, revenue_cents=3700),
            dict(order_date="2027-01-04", total_orders=1, paid_orders=0, revenue_cents=0),
            dict(order_date="2027-01-05", total_orders=1, paid_orders=1, revenue_cents=600),
        ])

    def test_corrections_and_late_versions(self):
        self.assertEqual(self.load_demo(), {
            "new_events": 6, "replayed_events": 1, "updated_orders": 4, "rebuilt_dates": 3,
        })
        report = warehouse.report(self.db)
        self.assertEqual((report["bronze_events"], report["silver_orders"]), (10, 5))
        self.assertEqual(report["gold_daily"], [
            dict(order_date="2027-01-03", total_orders=3, paid_orders=2, revenue_cents=1800),
            dict(order_date="2027-01-04", total_orders=2, paid_orders=2, revenue_cents=2500),
        ])
        self.assertTrue(warehouse.audit(self.db)["ok"])

    def test_reruns_are_idempotent(self):
        self.load_demo()
        before = self.snapshot()
        self.assertEqual(warehouse.ingest(self.db, BASE / "data/batch_02.jsonl"), {
            "new_events": 0, "replayed_events": 7, "updated_orders": 0, "rebuilt_dates": 0,
        })
        self.assertEqual(warehouse.ingest(self.db, BASE / "data/batch_01.jsonl"), {
            "new_events": 0, "replayed_events": 4, "updated_orders": 0, "rebuilt_dates": 0,
        })
        self.assertEqual(before, self.snapshot())

    def test_stale_arrival_and_logical_replay_do_not_change_marts(self):
        self.load_demo()
        before = self.snapshot()
        stale = event("E099", "O105", version=1, order_date="2027-01-04",
                      status="pending", amount_cents=1500)
        self.assertEqual(warehouse.ingest(self.db, self.batch(stale)), {
            "new_events": 1, "replayed_events": 0, "updated_orders": 0, "rebuilt_dates": 0,
        })
        after = self.snapshot()
        self.assertEqual(before["silver_orders"], after["silver_orders"])
        self.assertEqual(before["gold_daily"], after["gold_daily"])

    def test_conflicting_order_version_rolls_back_whole_batch(self):
        self.load_demo()
        before = self.snapshot()
        conflict = event("E099", "O105", version=1, order_date="2027-01-04",
                         status="paid", amount_cents=100)
        with self.assertRaisesRegex(warehouse.DataError, "conflicting order version"):
            warehouse.ingest(self.db, self.batch(event("E098"), conflict))
        self.assertEqual(before, self.snapshot())

    def test_event_id_collision_rolls_back_whole_batch(self):
        self.load_demo()
        before = self.snapshot()
        with self.assertRaisesRegex(warehouse.DataError, "event_id collision"):
            warehouse.ingest(self.db, self.batch(event("E098"), event("E001")))
        self.assertEqual(before, self.snapshot())

    def test_bad_field_validation_rolls_back(self):
        self.load_demo()
        before = self.snapshot()
        for overrides in ({"amount_cents": True}, {"amount_cents": -1},
                          {"order_date": "2027-02-30"}, {"status": "refund"},
                          {"version": 1.0}, {"unknown": "value"}):
            with self.subTest(overrides=overrides):
                with self.assertRaises(warehouse.DataError):
                    warehouse.ingest(self.db, self.batch(event("E098"), event("E099", **overrides)))
                self.assertEqual(before, self.snapshot())

    def test_duplicate_json_field_rejected(self):
        path = Path(self.temp.name) / "raw.jsonl"
        path.write_text('{"event_id":"E098","event_id":"E099"}\n', encoding="utf-8")
        with self.assertRaisesRegex(warehouse.DataError, "duplicate JSON field"):
            warehouse.ingest(self.db, path)
        self.assertEqual(warehouse.report(self.db)["bronze_events"], 0)

    def test_invalid_utf8_cli_rolls_back_after_valid_event(self):
        self.load_demo()
        before = self.snapshot()
        path = Path(self.temp.name) / "malformed_encoding.jsonl"
        # Ensure the valid event is read before a later decoder buffer fails.
        path.write_bytes(json.dumps(event("E098")).encode("utf-8") +
                         b"\n" + b"\n" * 9000 + b"\xff\n")
        result = subprocess.run(
            [sys.executable, str(BASE / "warehouse.py"), "--db", str(self.db_path),
             "ingest", str(path)], capture_output=True, text=True, check=False,
        )
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")
        self.assertIn("warehouse:", result.stderr)
        self.assertNotIn("Traceback", result.stderr)
        self.assertEqual(before, self.snapshot())

    def test_audit_catches_corruption(self):
        self.load_demo()
        with self.db:
            self.db.execute("UPDATE gold_daily SET revenue_cents=123")
        result = warehouse.audit(self.db)
        self.assertFalse(result["ok"])
        self.assertFalse(result["checks"]["gold_matches_recomputed_metrics"])
        self.assertTrue(result["checks"]["silver_matches_latest_versions"])

    def test_cli_exit_codes(self):
        self.load_demo()
        def run(*args):
            return subprocess.run(
                [sys.executable, str(BASE / "warehouse.py"), "--db", str(self.db_path), *args],
                capture_output=True, text=True, check=False,
            )
        good = run("audit")
        self.assertEqual(good.returncode, 0)
        self.assertTrue(json.loads(good.stdout)["ok"])
        bad = run("ingest", str(self.batch(event("E001"))))
        self.assertEqual(bad.returncode, 2)
        self.assertIn("event_id collision", bad.stderr)
        with self.db:
            self.db.execute("UPDATE silver_orders SET amount_cents=9999")
        failed = run("audit")
        self.assertEqual(failed.returncode, 1)
        self.assertFalse(json.loads(failed.stdout)["checks"]["silver_matches_latest_versions"])


if __name__ == "__main__":
    unittest.main()
