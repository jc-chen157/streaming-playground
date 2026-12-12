import unittest

from benchmarks.starrocks.layouts import project
from benchmarks.starrocks.workloads.resolve import QUERIES, UnsupportedQuery, columns, resolve


class ResolutionTest(unittest.TestCase):
    def test_every_same_entity_query_and_coarser_query(self):
        levels = ("10m", "hourly", "daily", "lifetime")
        self.assertEqual(12, len(project.TABLES))
        self.assertEqual(12, len(QUERIES))
        for layout, definition in project.TABLES.items():
            grain = definition["grain"]
            entity = layout.split("_")[1]
            ddl = project.ddl("test", layout)
            self.assertEqual(grain != "lifetime", "PARTITION BY" in ddl)
            self.assertEqual(102, ddl.count("BIGINT SUM NOT NULL"))
            names, expressions = project.projection(layout)
            self.assertEqual(len(definition["key"]) + 101, len(names))
            self.assertEqual(1 + 2 * len(names), len(expressions))
            for workload, query in QUERIES.items():
                with self.subTest(layout=layout, workload=workload):
                    if (entity != query["entity"] or
                            levels.index(grain) > levels.index(query["grain"])):
                        with self.assertRaises(UnsupportedQuery):
                            resolve(layout, workload, "narrow")
                        continue
                    for projection, width in (("narrow", 6), ("full", 102)):
                        sql = resolve(layout, workload, projection)
                        self.assertEqual(width, sql.count("SUM("))
                        self.assertEqual(width + (query["grain"] != "lifetime"),
                                         len(columns(workload, projection)))
                        self.assertIn("%(meter_id)s", sql)
                        self.assertEqual(query["grain"] != "lifetime", "%(end_ms)s" in sql)

    def test_rolls_up_hours_only_within_one_entity(self):
        sql = resolve("usage_organization_hourly", "organization_daily_30d", "narrow")
        self.assertIn("DATE_TRUNC('day', `bucket_start`)", sql)
        self.assertIn("%(organization_id)s", sql)
        self.assertNotIn("user_id", sql)
        with self.assertRaises(UnsupportedQuery):
            resolve("usage_user_hourly", "organization_daily_30d", "narrow")

    def test_lifetime_has_no_time_filter(self):
        sql = resolve("usage_company_daily", "company_lifetime", "narrow")
        self.assertNotIn("bucket_start", sql)
        self.assertNotIn("user_id", sql)
        self.assertNotIn("organization_id", sql)
        self.assertIn("HAVING COUNT(*) > 0", sql)


if __name__ == "__main__":
    unittest.main()
