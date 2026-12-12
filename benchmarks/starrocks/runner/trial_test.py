import errno
import json
import os
import tempfile
import unittest
from unittest.mock import patch

from benchmarks.starrocks.runner import evidence, trial
from benchmarks.starrocks.runner.resolve import ROOT, resolve

SPEC = (ROOT / "experiments/user-hourly.yaml").read_text()


class Runtime:
    def __init__(self):
        self.created = []
        self.cleaned = []
        self.failure = None
        self.digest = "stable"

    def cleanup(self, workspace):
        self.cleaned.append(workspace)

    def run_trial(self, config, directory):
        self.created.append(config["workspace"])
        if self.failure:
            raise self.failure
        duration = 2000000 if config["layout"] == "raw" else 1000000
        with (directory / "queries.jsonl").open("w") as stream:
            for phase, elapsed in (("warmup", 123456789), ("measure", duration)):
                print(json.dumps({"phase": phase, "elapsed_ns": elapsed}), file=stream)
        (directory / "samples.jsonl").write_text('{"phase":"measure","probe_ms":1.2}\n')
        return {"business_digest": self.digest, "verification": {"ok": True}}


class TrialTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.enterContext(patch.dict(os.environ, USAGE_RESULTS_DIR=tmp.name))
        self.definition = resolve(SPEC)
        self.study = trial.reserve("test", SPEC, self.definition)
        self.cell = self.definition["trials"][0]
        self.runtime = Runtime()

    def test_measurements_survive_teardown(self):
        folder = trial.run_cell(self.study, self.definition, self.cell, self.runtime)
        self.assertTrue(evidence.inspect(folder, self.cell)["eligible"])
        self.assertEqual(self.runtime.cleaned, self.runtime.created)
        self.assertEqual(evidence.load(self.study)["configs"], self.definition["configs"])
        with self.assertRaises(FileExistsError):
            trial.reserve("test", SPEC, self.definition)

    def test_failure_retained_and_retry_isolated(self):
        for failure in (RuntimeError("offset gone"), TimeoutError("final delta"), OSError(errno.ENOSPC, "full")):
            self.runtime.failure = failure
            folder = trial.run_cell(self.study, self.definition, self.cell, self.runtime)
            outcome = evidence.inspect(folder, self.cell)
            self.assertFalse(outcome["eligible"])
            self.assertIn(str(failure), outcome["reason"])
        self.assertEqual(self.runtime.cleaned, self.runtime.created)
        self.assertEqual(len(set(self.runtime.created)), 3)
        self.assertEqual(len(trial.history(self.study, self.cell)), 3)

    def test_invalid_verification_and_incomplete_marker(self):
        with patch.object(self.runtime, "run_trial", return_value={"verification": {"ok": False}}):
            folder = trial.run_cell(self.study, self.definition, self.cell, self.runtime)
        self.assertEqual(evidence.inspect(folder, self.cell)["reason"], "ValueError: verification failed")
        with patch.object(evidence, "seal", side_effect=OSError("archive full")):
            with self.assertRaises(OSError):
                trial.run_cell(self.study, self.definition, self.cell, self.runtime)
        self.assertEqual(evidence.inspect(folder.parent / "2", self.cell)["status"], "incomplete")
        self.assertEqual(self.runtime.cleaned[1:], self.runtime.created)

    def test_no_unsafe_study_names(self):
        for name in ("../oops", ".", "/tmp/external"):
            with self.assertRaises(ValueError):
                evidence.study_path(name)


if __name__ == "__main__":
    unittest.main()
