from collections import Counter
from datetime import UTC, datetime
import unittest
from unittest.mock import patch

from benchmarks.starrocks_only import (
    layouts,
    matrix_queries as q,
    matrix_runner as runner,
    planning,
    week_seed,
)


class MatrixTest(unittest.TestCase):
    def setUp(self):
        self.cfg = runner.configure(planning.read(planning.DEFAULT.with_name("annual-10k.yaml"))["config"])

    def test_utc_weeks_and_version_expansion(self):
        days = ["2025-12-31", "2026-01-04", "2026-01-05"]
        ddl = week_seed.weekly_ddl("date_trunc('day', usage_day)", "hourly", days)
        self.assertEqual(2, ddl.count("PARTITION p"))
        self.assertIn('p20251229 VALUES [("2025-12-29"), ("2026-01-05"))', ddl)
        self.assertIn("p20260105", ddl)
        with patch.object(
            layouts, "partition_versions", return_value={"2025-12-29": "old", "2026-01-05": "new"}
        ):
            v = week_seed.versions(None, "db", self.cfg | {"weekly": True}, days)
            self.assertEqual(["old", "old", "new"], list(v.values()))
            with self.assertRaises(ValueError):
                week_seed.versions(None, "db", self.cfg | {"weekly": True}, days[:-1])

    def test_trace_mix_and_calendar_bounds(self):
        a = list(q.trace(self.cfg, 0))
        self.assertEqual(a, list(q.trace(self.cfg, 0)))
        self.assertNotEqual(a, list(q.trace(self.cfg, 1)))
        self.assertEqual(Counter(q.MIX * 72), Counter(x["params"]["family"] for x in a))
        for family, start, end in [
            ("H24", "2026-01-29 23", "2026-01-30 23"),
            ("H168", "2026-01-23 23", "2026-01-30 23"),
            ("D365", "2025-01-31 00", "2026-01-31 00"),
            ("M3", "2025-11-01 00", "2026-01-31 00"),
            ("M12", "2025-02-01 00", "2026-01-31 00"),
        ]:
            dates = q.bounds(self.cfg, family)
            self.assertEqual(
                [start, end],
                [
                    datetime.fromtimestamp(dates[k] / 1000, UTC).strftime("%Y-%m-%d %H")
                    for k in ("start_ms", "end_ms")
                ],
            )

    def test_all_access_paths_and_calendar_sum(self):
        for mode, base, period in runner.CASES.values():
            cfg = self.cfg | dict(strategy=mode)
            for family, (grain, count) in q.FAMILIES.items():
                spec = q.spec("abc", cfg, family, layouts.METERS[0])
                self.assertEqual("query_time" if grain == "hour" else mode, spec["strategy"])
                self.assertEqual(count, spec["rows"])
                self.assertEqual(grain == "month", "date_trunc('month'" in spec["sql"])
                self.assertEqual(mode == "explicit_daily" and grain != "hour", layouts.DAILY in spec["sql"])
            if mode == "sync_rollup":
                self.assertEqual(base, period)
        rows = [
            (datetime(2025, 12, 30, 23), *([2] * 6)),
            (datetime(2025, 12, 31), *([1] * 6)),
            (datetime(2026, 1, 1), *([4] * 6)),
        ]
        self.assertEqual(
            ((datetime(2025, 12, 1), *([3] * 6)), (datetime(2026, 1, 1), *([4] * 6))),
            q._fold(rows, "month"),
        )


if __name__ == "__main__":
    unittest.main()
