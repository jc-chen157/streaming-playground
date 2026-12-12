import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from benchmarks.starrocks.runner import cli, evidence, report
from benchmarks.starrocks.runner.resolve import ROOT


class ReportTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.enterContext(patch.dict(os.environ, USAGE_RESULTS_DIR=tmp.name))
        self.spec = str(ROOT / "experiments/user-hourly.yaml")
        self.study = Path(tmp.name) / "first"
        self.workspaces = []
        self.fail_on = 0
        self.digest = "same"

    def command(self, *args, expected=0):
        out = io.StringIO()
        err = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = cli.main(list(args), runtime=self)
        self.assertEqual(code, expected, err.getvalue() + out.getvalue())
        return out.getvalue().strip()

    def run_trial(self, config, directory):
        self.assertNotIn(config["workspace"], self.workspaces)
        self.workspaces.append(config["workspace"])
        if len(self.workspaces) == self.fail_on:
            raise TimeoutError("injected timeout")
        if config["input"]["mode"] == "frozen":
            capture = Path(config["inputs_dir"]) / "trace.bin"
            if len(self.workspaces) == 1:
                capture.write_bytes(b"original")
            self.assertEqual(capture.read_bytes(), b"original")
        latency = 9000000 if config["layout"] == "raw" else 1000000
        samples = [{"phase": "warmup", "elapsed_ns": 500000000},
                   {"phase": "measure", "elapsed_ns": latency}]
        (directory / "queries.jsonl").write_text("".join(json.dumps(q) + "\n" for q in samples))
        logs = [
            {"phase": "warmup", "time_ns": 0, "lag_offsets": 99},
            {"phase": "measure", "time_ns": 10**9, "lag_offsets": 8,
             "loaded_rows": 20, "received_bytes": 1024},
            {"phase": "measure", "time_ns": 3 * 10**9, "lag_offsets": 2,
             "loaded_rows": 30, "received_bytes": 3072, "probe_ms": 2.3},
        ]
        (directory / "samples.jsonl").write_text("".join(json.dumps(q) + "\n" for q in logs))
        return {"business_digest": self.digest, "verification": {"ok": True},
                "producer": {"count": 9000, "elapsed_ns": 90 * 10**9}}

    def cleanup(self, workspace):
        self.assertIn(workspace, self.workspaces)

    def test_preview_resume_repeat_offline(self):
        self.assertEqual(json.loads(self.command("plan", self.spec))["trial_count"], 4)
        self.assertFalse(self.study.exists())
        self.fail_on = 2
        self.command("run", self.spec, "--study", "first", expected=1)
        self.command("verify", "first", expected=1)
        self.command("resume", "first", "--failed-only")
        self.assertEqual(len(self.workspaces), 5)
        attempts = json.loads(self.command("status", "first"))["attempts"]
        self.assertEqual(len(attempts), 5)
        self.assertEqual(sum(t["selected"] for t in attempts), 4)
        self.assertEqual(attempts[0]["producer_eps"], 100)
        self.assertEqual(attempts[0]["loader_rows_s"], 5)
        self.assertEqual(attempts[0]["loader_bytes_s"], 1024)
        self.assertEqual(attempts[0]["lag_offsets_s"], -3)
        self.command("repeat", "first", "--study", "second")
        data = json.loads(self.command("compare", "first", "second"))
        self.assertEqual([p["difference"] for p in data["studies"]["first"]], [-8, -8])
        self.command("cleanup", "first", "--resources-only")
        self.command("verify", "first")
        a = Path(self.command("report", "first"))
        b = Path(self.command("report", "first"))
        self.assertEqual(a.read_bytes(), b.read_bytes())
        self.assertEqual(a.with_name("summary.csv").read_bytes(), b.with_name("summary.csv").read_bytes())
        self.assertIn("injected timeout", a.read_text())

    def test_corrupt_attempt_excludes_only_its_pair(self):
        self.command("run", self.spec, "--study", "first")
        folder = self.study / "attempts/1/raw/1"
        (folder / "samples.jsonl").write_text("{}")
        self.command("verify", "first", expected=1)
        _, entries, pairs = report.describe(self.study)
        self.assertIn("checksum", entries[0]["reason"])
        self.assertEqual(sum("difference" in p for p in pairs), 1)
        self.command("resume", "first", "--failed-only")
        self.assertTrue((folder.parent / "2" / "outcome.json").exists())

    def test_incompatible_data_and_drift(self):
        self.command("run", self.spec, "--study", "first", "--blocks", "1")
        self.digest = "changed"
        self.command("repeat", "first", "--study", "other")
        self.command("compare", "first", "other", expected=1)
        with patch.object(evidence, "source", return_value={"files": {}}):
            self.command("resume", "first", "--failed-only", expected=1)
        (self.study / "inputs/changed").write_text("changed")
        self.command("verify", "first", expected=1)

    def test_frozen_repeat_and_seal(self):
        frozen = self.study.parent / "frozen.yaml"
        frozen.write_text(Path(self.spec).read_text().replace("mode: live", "mode: frozen"))
        self.command("run", str(frozen), "--study", "first", "--blocks", "1")
        self.command("repeat", "first", "--study", "copy")
        self.command("compare", "first", "copy")
        (self.study / "inputs/trace.bin").write_bytes(b"changed")
        self.command("verify", "copy")
        self.command("repeat", "first", "--study", "invalid", expected=1)

    def test_resume_interrupted_before_workspace_allocation(self):
        self.command("run", self.spec, "--study", "first", "--blocks", "1")
        # A partially created attempt cannot be used to infer a project to delete.
        (self.study / "attempts/1/raw/2").mkdir()
        self.command("resume", "first", "--failed-only")
        self.assertEqual(len(self.workspaces), 2)


if __name__ == "__main__":
    unittest.main()
