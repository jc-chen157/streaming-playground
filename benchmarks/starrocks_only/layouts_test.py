from datetime import datetime
import unittest
from unittest.mock import MagicMock, patch

from benchmarks.starrocks_only import layouts


def config(strategy="query_time"):
    return dict(
        strategy=strategy,
        starrocks={"replicas": 1, "buckets": 4},
        refresh_s=30,
        history={"end_utc": "2026-01-31T00:00:00Z"},
        reads={"days": 30, "projection": "narrow"},
    )


class LayoutsTest(unittest.TestCase):
    def test_same_hourly_ddl_different_initialization(self):
        shapes = {name: layouts.definitions("preview", config(name)) for name in layouts.INDEX}
        self.assertEqual(1, len({ddl["hourly"] for ddl in shapes.values()}))
        self.assertEqual({"hourly"}, shapes["query_time"].keys())
        self.assertEqual({"hourly", "daily"}, shapes["explicit_daily"].keys())
        for grain, table in shapes["explicit_daily"].items():
            cols = layouts.columns(grain)
            self.assertEqual(114 if grain == "hourly" else 113, len(cols))
            self.assertEqual(list(layouts.MEASURES), cols[-105:])
            self.assertEqual(102, table.count("BIGINT SUM NOT NULL"))
            self.assertEqual(3, table.count("BIGINT MAX NOT NULL"))
            self.assertIn("BUCKETS 4", table)
            self.assertEqual("usage_day" in cols, grain == "hourly")
        self.assertNotIn("bucket_start", shapes["sync_rollup"]["rollup"])
        self.assertIn("usage_day", shapes["sync_rollup"]["rollup"])
        self.assertIn("INTERVAL 30 SECOND", shapes["async_mv"]["mv"])
        self.assertEqual(102, shapes["async_mv"]["mv"].count("SUM("))
        self.assertEqual(3, shapes["async_mv"]["mv"].count("MAX("))

    def test_bounded_mv_refresh_is_opt_in(self):
        cfg = config("async_mv")
        self.assertIn('"partition_refresh_number"="-1"', layouts.definitions("preview", cfg)["mv"])
        ddl = layouts.definitions("preview", cfg | dict(mv_refresh_partitions=7))["mv"]
        self.assertIn('"partition_refresh_strategy"="strict"', ddl)
        self.assertIn('"partition_refresh_number"="7"', ddl)
        with self.assertRaises(ValueError):
            layouts.definitions("preview", cfg | dict(mv_refresh_partitions=-1))

    def test_read_paths_and_probe_grains(self):
        for meter in layouts.METERS:
            q = layouts.statement("trial", config(), meter)
            self.assertEqual(q, layouts.statement("trial", config("sync_rollup"), meter))
            self.assertEqual(6, q.count("SUM("))
            self.assertIn("< FROM_UNIXTIME(%(end_ms)s", q)
            self.assertIn(layouts.MV, layouts.statement("trial", config("async_mv"), meter))
        markers = [
            dict(company_id=1, organization_id=2, user_id=3, meter_id=f"probe_{i}") for i in range(2)
        ]
        h, args = layouts.probe_sql("trial", config("async_mv"), "hourly", markers)
        self.assertIn("bucket_start = %s", h)
        self.assertIn(layouts.HOURLY, h)
        self.assertEqual(
            (datetime(2026, 1, 30), datetime(2026, 1, 30, 23), 1, 2, 3, "probe_0", "probe_1"), args
        )
        d, args = layouts.probe_sql("trial", config("async_mv"), "daily", markers)
        self.assertIn(layouts.MV, d)
        self.assertNotIn("bucket_start", d)
        self.assertEqual(len(args), d.count("%s"))

    def test_guard_setup_and_wait_for_populated_mv(self):
        conf = config("async_mv")
        with patch.object(layouts, "query") as sql:
            with self.assertRaises(ValueError):
                layouts.initialize(None, "usage_direct", conf)
            sql.assert_not_called()
        db = "sr02_0123456789abcdef"
        with (
            patch.object(layouts, "query", return_value=[(db,)]) as sql,
            patch.object(layouts, "count", side_effect=[46, 46]),
            patch.object(layouts, "refreshes", return_value=[{"id": "mv1", "state": "SUCCESS"}]),
        ):
            self.assertEqual({"refresh_id": "mv1"}, layouts.initialize(None, db, conf))
            self.assertTrue(any("ADMIN SET FRONTEND" in call.args[1] for call in sql.call_args_list))
        with (
            patch.object(layouts, "query", return_value=[(db,)]),
            patch.object(layouts, "count", return_value=46),
            patch.object(layouts, "refreshes", return_value=[{"state": "FAILED"}]),
        ):
            with self.assertRaisesRegex(RuntimeError, "Initial MV refresh"):
                layouts.initialize(None, db, conf)

    def test_rollup_scan_evidence_and_storage(self):
        cfg = config("sync_rollup")
        profile = "  - Table: usage_user_hourly\n  - Rollup: usage_daily_rollup"
        self.assertEqual(layouts.ROLLUP, layouts.check_profile(profile, cfg))
        with self.assertRaises(RuntimeError):
            layouts.check_profile(profile, config())
        with patch.object(layouts, "query", return_value=[("    rollup: usage_user_hourly",)]):
            with self.assertRaises(RuntimeError):
                layouts.check_plan(None, "trial", cfg, {"meter_id": "api_requests"})
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value.fetchall.side_effect = [
            [(layouts.HOURLY,)],
            [
                ("", layouts.HOURLY, "2.000 MB", "1", "24"),
                ("", layouts.ROLLUP, "4.000 KB", "1", "1"),
                ("", "Total", "", "", ""),
            ],
        ]
        stats = layouts.storage(conn, "trial")
        self.assertEqual(4096, stats["daily_bytes"])
        self.assertEqual(2 * 1024**2 + 4096, stats["total_bytes"])

    def test_cold_fe_retries_only_missing_task_history(self):
        transient = layouts.ProgrammingError(1064, "Internal error processing getTaskRuns")
        bad_sql = layouts.ProgrammingError(1064, "bad query")
        with (
            patch.object(layouts, "query", side_effect=[transient, [], bad_sql]),
            patch.object(layouts.time, "sleep") as wait,
        ):
            self.assertEqual([], layouts.refreshes(None, "trial"))
            wait.assert_called_once_with(2)
            with self.assertRaisesRegex(layouts.ProgrammingError, "bad query"):
                layouts.refreshes(None, "trial")

    def test_missing_partitions_require_rescan(self):
        with patch.object(
            layouts,
            "query",
            return_value=[
                (layouts.HOURLY, "p20260130", 1, 90, 4, 1),
                (layouts.MV, "p20260130", 2, 11, 4, 1),
                (layouts.HOURLY, "p20260129", 3, 4, 4, 1),
            ],
        ):
            result = layouts.partition_versions(None, "trial", config("async_mv"))
        self.assertEqual({"2026-01-30": {layouts.HOURLY: ["1", "90"], layouts.MV: ["2", "11"]}}, result)


if __name__ == "__main__":
    unittest.main()
