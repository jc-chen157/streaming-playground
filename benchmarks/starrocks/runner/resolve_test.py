import unittest

import yaml

from benchmarks.starrocks.runner.resolve import ROOT, resolve

SPEC = (ROOT / "experiments/user-hourly.yaml").read_text()


class ResolveTest(unittest.TestCase):
    def test_trial_count_and_rate(self):
        preview = resolve(SPEC)
        self.assertEqual(preview["trial_count"], 4)
        self.assertEqual([t["variant"] for t in preview["trials"]], ["raw", "hourly", "hourly", "raw"])
        self.assertEqual({c["events"] for c in preview["configs"].values()}, {9000})
        self.assertEqual(resolve(SPEC, 1)["overrides"], {"blocks": 1})

    def test_mixed_study_archives_each_meter_query(self):
        spec = yaml.safe_load(SPEC)
        sql = resolve(SPEC)["sql"]["hourly"]
        self.assertIn("api_included_requests", sql)
        self.assertIn("storage_archive_byte_seconds", sql)
        self.assertIn("transfer_public_bytes", sql)
        spec["input"]["meters"] = ["unknown"]
        with self.assertRaises(ValueError):
            resolve(yaml.safe_dump(spec))

    def test_reject_uncontrolled_changes(self):
        for change in (
            {"baseline": "missing"}, {"forgotten": 0}, {"blocks": 1.5},
            {"variants": {"raw": {"layout": "raw"}, "bad": {"layout": "raw"}}},
            {"variants": {"raw": {"layout": "raw"}, "bad": {"seed": 77}}},
            {"variants": {"raw": {"layout": "raw"}, "bad": {"layout": "usage_user_daily", "seed": 77}}},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                resolve(yaml.safe_dump(yaml.safe_load(SPEC) | change))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            resolve(SPEC + "blocks: 1\n")

    def test_cache_modes_require_qualified_history(self):
        cold = SPEC.replace("cache: warm", "cache: cold")
        with self.assertRaisesRegex(ValueError, "hybrid"):
            resolve(cold)
        cold = cold.replace("mode: live", "mode: history").replace("environment: local", "environment: hybrid")
        with self.assertRaisesRegex(ValueError, "warm-up"):
            resolve(cold)
        self.assertEqual(resolve(cold.replace("warmup_s: 30", "warmup_s: 0"))["trial_count"], 4)
        with self.assertRaisesRegex(ValueError, "disjoint"):
            resolve(cold.replace("cache: cold", "cache: mixed"))

    def test_reject_unsupported_queries(self):
        for name in ("organization_daily_30d", "user_10m_1h"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                resolve(SPEC.replace("user_hourly_24h", name))


if __name__ == "__main__":
    unittest.main()
