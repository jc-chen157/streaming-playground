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
            user = entity == "user"
            self.assertEqual(3 if user else 0, ddl.count("BIGINT MAX NOT NULL"))
            self.assertEqual(user, "signup_region" in ddl)
            self.assertEqual(len(definition["key"]) + 101 + (2 if user else 0), len(names))
            self.assertEqual((2 if user else 1) + 2 * len(names), len(expressions))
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
                        extended = user and projection == "full"
                        self.assertEqual(3 if extended else 0, sql.count("MAX("))
                        self.assertEqual(extended, "signup_region" in sql)
                        self.assertEqual(width + (query["grain"] != "lifetime") + (6 if extended else 0),
                                         len(columns(workload, projection)))
                        self.assertIn("%(meter_id)s", sql)
                        self.assertEqual(query["grain"] != "lifetime", "%(end_ms)s" in sql)

    def test_user_rollups_keep_peak_and_dimension_semantics(self):
        for layout, units, region in (("raw", "usageUnits", "signupRegion"),
                                      ("usage_user_hourly", "max_usage_units", "signup_region")):
            sql = resolve(layout, "user_daily_30d", "full")
            self.assertIn(f"MAX(`{units}`) AS `max_usage_units`", sql)
            self.assertIn(f"`{region}`", sql.split("GROUP BY")[1])
            self.assertNotIn("SUM(`max_", sql)

    def test_narrow_reads_use_only_the_requested_meter(self):
        for meter, prefix in [("api_requests", "api_"), ("storage_byte_seconds", "storage_"),
                              ("egress_bytes", "transfer_")]:
            selected = columns("user_hourly_24h", "narrow", meter)
            self.assertEqual(["bucket_start", "usage_units"], selected[:2])
            self.assertTrue(all(name.startswith(prefix) for name in selected[2:]))
            for layout in ("raw", "usage_user_hourly"):
                sql = resolve(layout, "user_hourly_24h", "narrow", meter)
                self.assertEqual(6, sql.count("SUM("))
                for measure in selected:
                    self.assertIn(f"AS `{measure}`", sql)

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
