import unittest
from unittest.mock import MagicMock, patch

from benchmarks.starrocks.clients.python import runner
from benchmarks.starrocks.workloads.resolve import UnsupportedQuery, columns


class RunnerTest(unittest.TestCase):
    def setUp(self):
        self.conn = MagicMock()
        self.cur = self.conn.cursor.return_value.__enter__.return_value
        self.params = dict(company_id=1, organization_id=2, user_id=3, meter_id="api_requests",
                           start_ms=0, end_ms=86400000)
        self.args = (self.conn, "test_db", "raw", "user_hourly_24h", "narrow", self.params)
        self.cur.description = [(c,) for c in columns("user_hourly_24h", "narrow")]

    def test_timing_includes_fetch_and_excludes_profile(self):
        time = []
        self.cur.fetchall.side_effect = lambda: time.append("fetch") or [(1, 2, 3, 4, 5, 6, 7)]
        self.cur.fetchone.side_effect = [("query-id",), ("server profile",)]
        with patch.object(runner.time, "monotonic_ns", side_effect=lambda: time.append("clock") or len(time)):
            sample, rows = runner.run(*self.args, profile=True)
        self.assertEqual(["clock", "fetch", "clock"], time)
        self.assertEqual(2, sample["elapsed_ns"])
        self.assertEqual("query-id", sample["profile_id"])
        self.assertEqual("server profile", sample["profile"])
        self.assertIsNone(sample["error"])
        self.assertEqual(1, len(rows))
        select = self.cur.execute.call_args_list[1].args
        self.assertIn("FROM `test_db`.`raw`", select[0])
        self.assertIn("%(user_id)s", select[0])
        self.assertEqual(self.params, select[1])

    def test_timeout_and_wrong_column(self):
        self.cur.description = [("wrong",)]
        sample, _ = runner.run(*self.args)
        self.assertIn("Unexpected result", sample["error"])
        self.cur.execute.side_effect = TimeoutError("query deadline")
        sample, rows = runner.run(*self.args)
        self.assertTrue(sample["timeout"])
        self.assertEqual("query deadline", sample["error"])
        self.assertEqual((), rows)

    def test_invalid_request_never_connects(self):
        self.conn.reset_mock()
        with self.assertRaises(UnsupportedQuery):
            runner.run(self.conn, "test_db", "usage_user_hourly", "organization_daily_30d",
                       "narrow", self.params)
        self.params.update(start_ms=1)
        with self.assertRaises(ValueError):
            runner.run(*self.args)
        self.conn.cursor.assert_not_called()


if __name__ == "__main__":
    unittest.main()
