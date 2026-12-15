import json
import re
import unittest
from unittest.mock import MagicMock

from benchmarks.starrocks.layouts import loader, project


def job(layout="usage_user_hourly", **options):
    return loader.routine_load("trial", layout, "events", "broker:9092",
                               "http://registry/apis/ccompat/v7", {4: 900, 1: 8}, **options)


class LoaderTest(unittest.TestCase):
    def test_raw_preserves_wire_names(self):
        sql = project.ddl("trial", "raw")
        self.assertEqual(162, sql.count("NOT NULL"))
        self.assertIn("DUPLICATE KEY", sql)
        self.assertIn("`occurredAt` BIGINT", sql)
        self.assertIn("`apiCached` BOOLEAN", sql)
        self.assertEqual(162, len(project.projection("raw")[0]))

    def test_hourly_projection(self):
        sql = project.ddl("trial", "usage_user_hourly")
        self.assertIn("AGGREGATE KEY (`company_id`, `organization_id`, `user_id`, "
                      "`meter_id`, `bucket_start`, `user_created_at`, `signup_region`, `signup_channel`)", sql)
        self.assertEqual(102, sql.count("BIGINT SUM NOT NULL"))
        self.assertIn("PARTITION BY date_trunc('day', bucket_start)", sql)
        load = job()
        paths = json.loads(re.search(r'"jsonpaths" = \'([^\']+)\'', load)[1])
        self.assertEqual(111, len(paths))
        self.assertIn("`event_count` = 1", load)
        self.assertIn(f"`api_items_read` = src_{paths.index('$.apiItemsRead') + 1},", load)
        cached = paths.index("$.apiCached") + 1
        self.assertIn(f"`api_cached_events` = CAST(CAST(src_{cached} AS BOOLEAN) AS BIGINT)", load)
        self.assertIn("DIV 3600000", load)
        self.assertIn("$.queueDepth", load)
        self.assertIn("$.roundTripMs", load)
        self.assertIn("$.signupRegion", load)
        self.assertEqual(1, paths.count("$.usageUnits"))
        slot = paths.index("$.usageUnits") + 1
        self.assertIn(f"`usage_units` = src_{slot},", load)
        self.assertIn(f"`max_usage_units` = src_{slot},", load)
        self.assertIn("`max_queue_depth` BIGINT MAX NOT NULL", sql)
        self.assertNotIn("REPLACE", sql)
        self.assertIn("\"kafka_partitions\" = '1,4'", load)
        self.assertIn("\"kafka_offsets\" = '8,900'", load)
        self.assertIn("\"max_error_number\" = '0'", load)

    def test_committed_deltas_preserve_source_count(self):
        sql = job(delta=True)
        self.assertIn("read_committed", sql)
        self.assertIn("`event_count` = src_9", sql)
        self.assertIn("$.max_queue_depth", sql)
        self.assertIn("$.signup_channel", sql)
        self.assertEqual(project.DELTA_NAMES, project.projection("usage_user_hourly", delta=True)[0])
        self.assertIn("$.bucket_start", sql)
        self.assertNotIn("$.occurredAt", sql)
        with self.assertRaises(ValueError):
            job("raw", delta=True)

    def test_fail_before_side_effects(self):
        conn = MagicMock()
        for db, topic, starts in (("bad.value", "events", {0: 0}),
                                  ("demo", "bad'quote", {0: 0}), ("demo", "events", {})):
            with self.assertRaises(ValueError):
                loader.start(conn, db, "raw", topic, "broker", "http://registry", starts)
        conn.cursor.assert_not_called()

    def test_wait_requires_valid_progress_and_visibility(self):
        conn = MagicMock()
        current = conn.cursor.return_value.__enter__.return_value.fetchone
        row = {"State": "RUNNING", "Progress": '{"0":"4","1":"OFFSET_BEGINNING"}',
               "Statistic": '{"loadedRows":3,"errorRows":0,"unselectedRows":0,"receivedBytes":12}'}
        current.side_effect = [row, (3,)]
        self.assertEqual({0: 4}, loader.wait(conn, "demo", "raw", 3, last_offsets={0: 4})["progress"])
        current.side_effect = [row, (3,)]
        with self.assertRaises(TimeoutError):
            loader.wait(conn, "demo", "raw", 3, 0, last_offsets={0: 5})
        current.side_effect = [row, (4,)]
        with self.assertRaises(loader.LoadError):
            loader.wait(conn, "demo", "raw", 3)
        current.side_effect = [dict(row, State="PAUSED")]
        with self.assertRaises(loader.LoadError):
            loader.wait(conn, "demo", "raw", 3)
        current.side_effect = [dict(row, Statistic=row["Statistic"].replace("Rows\":0", "Rows\":1"))]
        with self.assertRaises(loader.LoadError):
            loader.wait(conn, "demo", "raw", 3)


if __name__ == "__main__":
    unittest.main()
