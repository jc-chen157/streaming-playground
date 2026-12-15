import hashlib
import unittest
from unittest.mock import MagicMock, patch

from benchmarks.starrocks_only import comparison as c, layouts, planning, truth


class ComparisonTest(unittest.TestCase):
    def test_calendar_inventory(self):
        days = ["2025-01-31", "2025-02-01"]
        rows = [
            ("$shadow_automatic_partition", 1, 1, 4, 1),
            ("p202501", 2, 2, 4, 1),
            ("p202502", 3, 2, 4, 1),
        ]
        with patch.object(layouts, "query", return_value=rows):
            self.assertEqual(len(c._inventory(None, "test", "monthly", days)), 2)
            with self.assertRaises(ValueError):
                c._inventory(None, "test", "monthly_one", days)
            with self.assertRaises(ValueError):
                c._inventory(None, "test", "monthly", ["2025-01-31", "2025-03-01"])

    def test_same_row_count_does_not_hide_corruption(self):
        conn = MagicMock()
        rows = conn.cursor.return_value.__enter__.return_value
        sha = hashlib.sha256(b"key,123\n").hexdigest()
        expected = {"2025-01-01": {"daily": dict(rows=1, sha256=sha)}}
        rows.__iter__.side_effect = [iter([("key,123",)]), iter([("key,124",)])]
        c._daily_hashes(conn, "test", expected)
        with self.assertRaises(truth.Mismatch):
            c._daily_hashes(conn, "test", expected)

    def test_layouts(self):
        cfg = planning.read(planning.DEFAULT)["configs"]["explicit_daily"]
        ddl = {n: c.daily_ddl("preview", cfg, n) for n in c.LAYOUTS if n != "rollup"}
        self.assertEqual(len(set(ddl.values())), 6)
        self.assertIn("date_trunc('month'", ddl["monthly"])
        self.assertIn("date_trunc('year'", ddl["yearly"])
        self.assertIn("BUCKETS 1", ddl["monthly_one"])
        self.assertIn("organization_id, user_id)", ddl["monthly_user"])
        self.assertIn("AGGREGATE KEY (`bucket_start`, `company_id`", ddl["monthly_time"])
        self.assertTrue(ddl["monthly_time"].splitlines()[1].startswith("  `bucket_start`"))
        with self.assertRaises(KeyError):
            c.daily_ddl("preview", cfg, "unexpected")

    def test_stop_requires_repeated_direction(self):
        base = dict(cpu=1, batch_ms=600, daily_p95_s=10, miss_pct=0)
        high = base | dict(batch_ms=750)
        self.assertEqual(c.stop_reasons([high] * 2, [base] * 2), ["batch_ms:daily_higher"])
        self.assertFalse(c.stop_reasons([high, base], [base, high]))
        self.assertFalse(c.stop_reasons([high, base | dict(cpu=2)], [base] * 2))
        self.assertFalse(c.stop_reasons([base | dict(batch_ms=749)] * 2, [base] * 2))
        with self.assertRaises(ValueError):
            c.stop_reasons([], [base])
