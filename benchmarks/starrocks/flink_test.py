import unittest
from unittest.mock import Mock, patch

from benchmarks.starrocks import flink


class FlinkTest(unittest.TestCase):
    def test_waits_for_checkpoint_triggered_after_flush(self):
        latest = [
            {"completed": {"id": 1, "trigger_timestamp": 100, "latest_ack_timestamp": 5000}},
            {"completed": {"id": 2, "trigger_timestamp": 3000}},
        ]
        with patch.object(flink, "_running", return_value=True), \
             patch.object(flink, "_latest", side_effect=latest), \
             patch.object(flink.time, "time", return_value=1.0), \
             patch.object(flink.time, "sleep"):
            result = flink.drain({"flink_flush_s": 2}, "job", 2)
        self.assertEqual(result["id"], 2)

    def test_failed_job_does_not_count_as_drained(self):
        responses = [{"state": "FAILED"}, {"root-exception": "registry unavailable"}]
        with patch.object(flink, "_rest", side_effect=responses):
            with self.assertRaisesRegex(RuntimeError, "registry unavailable"):
                flink.drain({"flink_flush_s": 1}, "job", 3)

    def test_only_fresh_topics_can_prove_recovery(self):
        with patch.object(flink, "_consumer") as factory:
            consumer = Mock()
            factory.return_value = (consumer, [0])
            consumer.end_offsets.return_value = {0: 2}
            with self.assertRaisesRegex(ValueError, "fresh"):
                flink._fresh({})
            consumer.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
