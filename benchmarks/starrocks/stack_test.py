import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from benchmarks.starrocks import stack


class OwnershipTest(unittest.TestCase):
    def test_scoped_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(stack, "ROOT", Path(tmp)), \
             patch.object(stack, "compose") as run, patch.object(stack, "http", return_value=[]):
            state = stack.up("test", "kafka")
            self.assertEqual(stack.read("test"), state)
            with self.assertRaises(FileExistsError):
                stack.up("test", "kafka")
            stack.cleanup("test")
            stack.cleanup("test")
            self.assertEqual(run.call_count, 2)
            self.assertEqual(run.call_args.args[0], state)
            self.assertIn("down", run.call_args.args)

    def test_local_flink_uses_shared_grafana_by_default(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(stack, "ROOT", Path(tmp)), \
             patch.dict(os.environ, clear=True), patch.object(stack, "http", return_value=[]), \
             patch.object(stack.subprocess, "run") as run, \
             patch.object(stack.subprocess, "check_output", return_value="127.0.0.1:14000\n"):
            state = stack.up("demo", "local-flink")
            self.assertEqual(stack.read("demo"), state)
            self.assertIn("127.0.0.1:14000/", state["dashboard"])
            self.assertTrue(state["dashboard"].endswith("?var-workspace=demo"))
            stack.cleanup("demo")
            backend, start, stop = run.call_args_list
            self.assertIn("compose.grafana.yaml", backend.args[0])
            self.assertIn("compose.telemetry.yaml", start.args[0])
            env = start.kwargs["env"]
            self.assertEqual(env["USAGE_WORKSPACE"], "demo")
            self.assertEqual(json.loads(env["USAGE_FLINK_TARGETS"]), ["jobmanager:9249", "taskmanager:9249"])
            self.assertIn("metrics.reporter.prom.port: 9249", env["USAGE_FLINK_REPORTER"])
            self.assertIn(state["project"], stop.args[0])
            self.assertNotIn("compose.grafana.yaml", stop.args[0])

    def test_local_grafana_default_and_explicit_switch(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(stack, "ROOT", Path(tmp)), \
             patch.object(stack, "_start_grafana") as grafana, patch.object(stack, "compose"), \
             patch.object(stack, "http", return_value=[]):
            for flag, enabled in ((None, True), ("1", True), ("0", False)):
                with self.subTest(flag=flag), patch.dict(os.environ, clear=True):
                    if flag is not None:
                        os.environ["USAGE_GRAFANA"] = flag
                    state = stack.up(f"test-{flag or 'default'}", "local")
                    self.assertEqual(enabled, state["telemetry"])
                    self.assertEqual(enabled, grafana.called)
                    grafana.reset_mock()

    def test_no_collector_for_kafka_or_opted_out_workspaces(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(stack, "ROOT", Path(tmp)), \
             patch.object(stack.subprocess, "run") as run, patch.object(stack, "http", return_value=[]):
            for profile, flag in (("kafka", "1"), ("local-flink", "0")):
                with patch.dict(os.environ, USAGE_GRAFANA=flag):
                    state = stack.up(profile, profile)
                self.assertFalse(state["telemetry"])
                self.assertNotIn("compose.telemetry.yaml", run.call_args.args[0])
                self.assertNotIn("dashboard", state)

    def test_refuse_unowned_project(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(stack, "ROOT", Path(tmp)):
            folder = stack.workspace("test")
            folder.mkdir(parents=True)
            (folder / "owner.json").write_text(json.dumps({"project": "streaming-playground"}))
            with self.assertRaises(ValueError):
                stack.cleanup("test")
            with self.assertRaises(ValueError):
                stack.workspace("../order")


if __name__ == "__main__":
    unittest.main()
