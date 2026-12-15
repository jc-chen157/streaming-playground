import contextlib
import csv
import gzip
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

    def test_partial_run_still_writes_portable_pages_for_every_config(self):
        self.fail_on = 1
        preview = Path(self.command("run", self.spec, "--study", "first", "--blocks", "1", expected=1))
        self.assertEqual("comparison.html", preview.name)
        self.assertIn("No complete matched blocks", preview.read_text())
        self.assertIn("injected timeout", preview.with_name("config-raw.html").read_text())
        self.assertIn("not attempted", preview.with_name("config-hourly.html").read_text())
        with preview.with_name("coverage.csv").open() as stream:
            self.assertIn("source", next(csv.reader(stream)))

    def test_daily_study_reduces_phases_and_produces_html_from_offline_files(self):
        cfg = dict(input=dict(mode="live", rate_eps=10), timing=dict(measure_s=10),
                   workload=dict(cache="warm", id="user_daily_30d", clients=1),
                   path="flink", daily_strategy="flink_daily")
        attempt = self.study / "attempts/1/flink_daily/1"
        (attempt / "metrics").mkdir(parents=True)
        (self.study / "reports").mkdir()
        with (attempt / "queries.jsonl").open("w") as stream:
            for phase, duration in (("warmup", 999), ("measure", 22), ("settled", 8)):
                row = dict(phase=phase, rows=10, elapsed_ns=duration*10**6, queue_ns=10**6, scan_rows=700, scan="usage_user_daily")
                print(json.dumps(row), file=stream)
            print(json.dumps(dict(phase="measure", missed=True)), file=stream)
        probes = dict(phase="measure", probe_ms=11500, hourly_probe_ms=8700)
        (attempt / "samples.jsonl").write_text(json.dumps(probes) + "\n")
        with gzip.open(attempt / "metrics/series.jsonl.gz", "wt") as stream:
            for source in ("starrocks", "jobmanager", "taskmanager"):
                for t, v in ((0, 5), (4000, 6), (10000, 8)):
                    for metric, value in (("cpu_time", v), ("memory", t + 500)):
                        point = dict(phase="measure", source=source, metric=metric, elapsed_ms=t, value=value)
                        print(json.dumps(point), file=stream)
        check = dict(phase="measure", source="starrocks", metric="cpu_time", observed=3,
                     expected=3, fraction=1, max_gap_s=6, ok=True)
        evidence.write(attempt / "metrics/coverage.json", {"series": [check], "ok": True})

        stats = report._measure(attempt, cfg, {"storage": {"total_bytes": 1024}})
        self.assertEqual(stats["query_p95_ms"], 22)
        self.assertEqual(stats["settled_query_p95_ms"], 8)
        self.assertEqual(stats["scheduled_p95_ms"], 23)
        self.assertEqual(stats["missed"], 1)
        self.assertEqual(stats["successes"], 1)
        self.assertEqual(stats["combined_cpu_time"], 9)
        self.assertEqual(stats["starrocks_memory_mean"], 2900)
        self.assertEqual(stats["mean_scan_rows"], 700)
        self.assertEqual(stats["probe_p95_ms"], 11500)
        self.assertEqual(stats["hourly_probe_p95_ms"], 8700)
        names = ("query_time", "flink_daily")
        definition = dict(question="<script>unsafe()</script>", metric="query_p95_ms",
                          interpretation="Compare daily", baseline="query_time", factor="daily_strategy",
                          sql={name: "SELECT '<img>'" for name in names},
                          configs={name: cfg | {"daily_strategy": name} for name in names},
                          trials=[dict(variant=name, block=1) for name in names])
        rows = [stats | cell | dict(selected=True, business_digest="same", trace_digest="trace", environment_digest="hardware",
                                    status="complete", attempt=1, reason="") for cell in definition["trials"]]
        rows[0]["query_p95_ms"] = 20
        pairs = list(report.pairs(definition, rows))
        self.assertEqual(pairs[0]["difference_pct"], 10)
        folder = report.report(self.study, definition, rows, pairs)
        comparison = (folder / "comparison.html").read_text()
        self.assertIn("Daily freshness budgets", comparison)
        self.assertIn("config-flink_daily.html", comparison)
        self.assertNotIn("<script>", comparison)
        daily = (folder / "config-flink_daily.html").read_text()
        self.assertIn("&lt;img&gt;", daily)
        self.assertIn("<polyline", daily)
        self.assertIn("Metric coverage", daily)
        self.assertIn("usage_user_daily", daily)
        self.assertIn("Settled", daily)
        self.assertIn("starrocks,cpu_time", (folder / "coverage.csv").read_text())
        self.assertIn("combined_cpu_time", (folder / "phase_metrics.csv").read_text())

    def test_incomplete_or_mismatched_daily_block_cannot_be_scored(self):
        names = ("query_time", "flink_daily", "async_mv")
        definition = dict(metric="query_p95_ms", baseline="query_time", factor="daily_strategy",
                          configs={name: {} for name in names},
                          trials=[dict(variant=name, block=1) for name in names])
        rows = [cell | dict(selected=True, trace_digest="trace", business_digest="same", environment_digest="hardware",
                            successes=2, empty_results=0, query_p95_ms=2) for cell in definition["trials"]]
        self.assertTrue(all("reason" in p for p in report.pairs(definition, rows[:-1])))
        rows[-1]["trace_digest"] = "different"
        self.assertTrue(all("trace_digest" in p["reason"] for p in report.pairs(definition, rows)))
        container = dict(image="img", cpus=4, memory=8, id="worker")
        digest = report._environment_digest({"starrocks": container})
        self.assertEqual(digest, report._environment_digest({"starrocks": container | {"id": "new"}}))
        self.assertNotEqual(digest, report._environment_digest({"starrocks": container | {"cpus": 2}}))
        rows[-1].update(trace_digest="trace", environment_digest=digest)
        self.assertTrue(all("environment_digest" in p["reason"] for p in report.pairs(definition, rows)))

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
