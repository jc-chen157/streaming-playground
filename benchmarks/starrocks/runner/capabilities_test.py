import os
import tempfile
import unittest
from unittest.mock import patch

from benchmarks.starrocks.runner import capabilities, trial
from benchmarks.starrocks.runner.resolve import ROOT, resolve

EXPERIMENTS = ROOT / "experiments"


class CapabilitiesTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.enterContext(patch.dict(os.environ, USAGE_RESULTS_DIR=tmp.name))

    def test_library(self):
        specs = {s.stem: resolve(s.read_text()) for s in EXPERIMENTS.glob("*.yaml")}
        self.assertGreaterEqual(len(specs), 6)
        self.assertEqual(specs["flush"]["trial_count"], 9)
        for cfg in specs["organization-day"]["configs"].values():
            self.assertTrue(cfg["layout"].startswith("usage_organization_"))
            self.assertEqual(cfg["input"]["history_days"], 30)
        self.assertEqual(capabilities.required(specs["storage"]), ["hybrid", "nvme"])

    def test_no_flink_without_committed_only_fixture(self):
        text = (EXPERIMENTS / "flink-path.yaml").read_text()
        definition = resolve(text)
        with self.assertRaisesRegex(ValueError, "flink-recovery"):
            trial.reserve("denied", text, definition)
        with self.assertRaises(ValueError):
            capabilities.qualify("local-flink", {"read_committed": False})
        capabilities.qualify("local-flink", {"read_committed": True})
        self.assertIn("local-flink", capabilities.proofs(definition))

    def test_storage_profiles(self):
        definition = resolve((EXPERIMENTS / "storage.yaml").read_text())
        nvme = {"role": "BE", "nvme": True}
        hybrid = {"role": "CN", "nvme": True, "volume_active": True, "cache_bytes": 500}
        with self.assertRaises(ValueError):
            capabilities.qualify("nvme", hybrid)
        with self.assertRaises(ValueError):
            capabilities.qualify("hybrid", hybrid | {"cache_bytes": 0})
        capabilities.qualify("nvme", nvme)
        capabilities.qualify("hybrid", hybrid)
        self.assertEqual(set(capabilities.proofs(definition)), {"hybrid", "nvme"})


if __name__ == "__main__":
    unittest.main()
