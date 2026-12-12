import random
import unittest
from benchmarks.starrocks.measurement import lag, parameters, remote_read, server_time
from benchmarks.starrocks.runtime import Clock


class MeasurementTest(unittest.TestCase):
    def test_cache_evidence(self):
        self.assertFalse(remote_read(None))
        self.assertFalse(remote_read(" - CompressedBytesReadRemote: 0 B"))
        self.assertTrue(remote_read(" - CompressedBytesReadRemote: 1.25 MB"))

    def test_server_total(self):
        self.assertEqual(server_time("  - Total: 1s25.5ms\n  - QueryCpuTime: 4s"), 1025500000)
        self.assertIsNone(server_time("  - QueryCpuTime: 4s"))

    def test_boundaries(self):
        clock = Clock({"warmup_s": 2, "measure_s": 1})
        clock.start(10**9)
        self.assertEqual([clock(i * 10**9) for i in range(5)],
                         ["prepare", "warmup", "warmup", "measure", "drain"])

    def test_last_inclusive(self):
        self.assertEqual(lag({0: 3, 1: 4, 2: 0}, {0: 2, 1: 1}), 2)
        self.assertEqual(lag({0: 3, 1: 4}, {0: 2, 1: 3}), 0)

    def test_trace(self):
        config = dict(input=dict(epoch_utc="2026-01-01T00:00:00Z", history_days=60,
                                 companies=4, organizations_per_company=2,
                                 users_per_organization=10, meters=["requests"]),
                      workload=dict(id="organization_daily_30d"))
        params = parameters(config, random.Random(366))
        self.assertEqual(params, parameters(config, random.Random(366)))
        self.assertEqual(params["end_ms"] - params["start_ms"], 30 * 86400000)


if __name__ == "__main__":
    unittest.main()
