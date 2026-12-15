from datetime import datetime
import unittest
from unittest.mock import patch

from benchmarks.starrocks import daily_sql as daily, stack
from benchmarks.starrocks.layouts import project
from benchmarks.starrocks.verification import truth


def config(strategy, projection="narrow"):
    return dict(daily_strategy=strategy, buckets=4, refresh_s=30, input={"partitions": 3}, batch_s=5,
                workload={"id": "user_daily_30d", "projection": projection})


def event(epoch, units):
    row = {f["name"]: f["default"] for f in project.RAW_FIELDS if "default" in f}
    return dict(row, companyId=1, organizationId=2, userId=3, meterId="api_requests", occurredAt=epoch,
                userCreatedAt=1500000000123, signupRegion="ca-central", signupChannel="partner",
                usageUnits=units, apiCached=True, queueDepth=7, roundTripMs=80)


class DailySqlTest(unittest.TestCase):
    def test_same_hourly_objects_different_daily_materialization(self):
        configs = {strategy: daily.definitions("trial", config(strategy)) for strategy in daily.INDEX}
        for key in ("hourly", "load_" + daily.HOURLY):
            self.assertEqual(len({cfg[key] for cfg in configs.values()}), 1)
        base = configs["query_time"]
        self.assertEqual(len(base), 2)
        self.assertIn("date_trunc('day', usage_day)", base["hourly"])
        self.assertIn("BUCKETS 4", base["hourly"])
        self.assertIn("DIV 86400000", base["load_" + daily.HOURLY])
        self.assertIn("DIV 3600000", base["load_" + daily.HOURLY])
        self.assertNotIn("usage_day", project.ddl("dev", daily.HOURLY))
        self.assertIn(stack.DAILY, configs["flink_daily"]["load_" + daily.DAILY])
        self.assertEqual(project.DAILY_NAMES, project.projection(daily.DAILY, delta=True)[0])
        rollup = configs["sync_rollup"]["rollup"]
        self.assertIn("ADD ROLLUP", rollup)
        self.assertIn("usage_day", rollup)
        self.assertNotIn("bucket_start", rollup)
        mv = configs["async_mv"]["mv"]
        self.assertIn("INTERVAL 30 SECOND", mv)
        self.assertEqual(102, mv.count("SUM("))
        self.assertEqual(3, mv.count("MAX("))

    def test_daily_queries_and_probes_select_distinct_scans(self):
        for projection in ("full", "narrow"):
            q = daily.statement("trial", config("query_time", projection), "api_requests")
            r = daily.statement("trial", config("sync_rollup", projection), "api_requests")
            self.assertEqual(q, r)
            self.assertIn("`usage_day` AS `bucket_start`", q)
            self.assertIn(" < FROM_UNIXTIME", q)
        self.assertIn("GROUP BY meter_id, bucket_start", daily.probe_sql("trial", config("async_mv"), "hourly", 1))
        self.assertIn("GROUP BY meter_id, usage_day", daily.probe_sql("trial", config("async_mv"), "daily", 1))
        self.assertIn(daily.MV, daily.probe_sql("trial", config("async_mv"), "daily", 2))
        self.assertEqual(2, daily.probe_sql("trial", config("flink_daily"), "daily", 2).count("%s"))

    def test_wrong_plan_or_profile_fails_even_if_table_matches(self):
        with patch.object(daily, "query", return_value=[("   TABLE: usage_user_hourly",),
                                                        ("   rollup: usage_user_hourly",)]):
            with self.assertRaisesRegex(RuntimeError, "Wrong physical scan"):
                daily._explain(None, "SELECT", None, daily.ROLLUP)
        cfg = config("sync_rollup")
        profile = "  - Rollup: usage_daily_rollup\n  - Table: usage_user_hourly"
        self.assertEqual(daily.ROLLUP, daily.check_profile(profile, cfg))
        for bad in (None, "- Table: usage_user_hourly", profile + "\n - Rollup: usage_user_hourly"):
            with self.assertRaisesRegex(RuntimeError, "runtime scan"):
                daily.check_profile(bad, cfg)

    def test_short_refresh_isolation(self):
        with patch.object(daily, "query") as sql:
            with self.assertRaisesRegex(ValueError, "trial-owned"):
                daily.setup(None, dict(profile="local-flink", workspace="dev"), "fake", config("async_mv"))
        self.assertFalse(any("ADMIN" in call.args[1] for call in sql.call_args_list))
        with self.assertRaises(ValueError):
            daily.definitions("bad", config("async_mv") | {"refresh_s": "1)"})

    def test_replay_oracle_matches_all_requested_keys_and_late_days(self):
        start = 1767225600000
        second = start + 86400000
        events = [event(start, 10), event(start+1000, 2), event(start+3600000, 5),
                  event(second, 7), event(start+2000, 3), dict(event(start, 500), userId=4)]
        p = dict(company_id=1, organization_id=2, user_id=3, meter_id="api_requests",
                 start_ms=start, end_ms=start+30*86400000)
        params = [p, dict(p, user_id=4), p, dict(p, user_id=8)]
        for projection in ("narrow", "full"):
            results = daily.expected_queries(iter(events), config("query_time", projection), params)
            self.assertEqual([truth.expected_query(events, "user_daily_30d", projection, x)
                              for x in params], results)
        self.assertEqual((4, 20), results[0][0][1:3])
        self.assertEqual(10, results[0][0][-6])
        self.assertEqual((1, 7), results[0][1][1:3])

    def test_storage_and_refreshes(self):
        with patch.object(daily, "query", side_effect=[
            [(daily.HOURLY,)], [("", daily.ROLLUP, "1.000 KB", "1", "5"),
                                ("", daily.HOURLY, "2.000 KB", "1", "10"),
                                ("", "Total", "3.000 KB", "2", "")]]):
            snap = daily.storage(None, "trial")
        self.assertEqual(3072, snap["total_bytes"])
        self.assertEqual(1024, snap["daily_bytes"])
        now = datetime(2026, 1, 1)
        with patch.object(daily, "query", return_value=[("r", "SUCCESS", now, now, None,
                                                        '{"mvPartitionsToRefresh":["p20260101"]}')]):
            self.assertEqual(["p20260101"], daily.refreshes(None, "trial")[0]["partitions"])


if __name__ == "__main__":
    unittest.main()
