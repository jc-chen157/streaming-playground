import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import usage_grafana as grafana, usage_progress as progress


class StudyToolsTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.study = Path(temp.name)
        self.attempt = self.study / "attempts/1/query_time/1"
        (self.attempt / "definitions").mkdir(parents=True)
        cfg = {"daily_strategy": "query_time", "input": {"mode": "live"},
               "timing": dict(warmup_s=60, ingest_s=120, measure_s=180, drain_timeout_s=180)}
        self.definition = {"trials": [dict(block=1, variant=v) for v in ("query_time", "flink_daily")],
                           "configs": {"query_time": cfg, "flink_daily": cfg}}
        self.manifest = dict(study="example", workspace="trial0123456789abcde", variant="query_time",
                             block=1, attempt=1, started_at="1970-01-01T00:00:00Z",
                             runtime={"dashboard": "http://127.0.0.1:13030/d/starrocks-usage"})
        (self.attempt/"manifest.json").write_text(json.dumps(self.manifest))
        (self.attempt/"definitions/config.json").write_text(json.dumps(cfg))
        self.markers = dict(warmup=60, ingest=120, measure=240, drain=420, verify=435, settled=495, end=675)
        with (self.attempt/"phases.jsonl").open("w") as output:
            for phase, stamp in self.markers.items():
                print(json.dumps({"phase": phase, "time_ns": stamp*10**9}), file=output)

    def test_schedule_is_not_a_record_of_completed_phases(self):
        with (self.attempt/"phases.jsonl").open("a") as output:
            output.write('{"phase":')
        for now, expected in ((30, "starting services"), (60, "warm-up"), (123, "ingestion"),
                              (240, "concurrent queries"), (432, "draining"), (490, "verification"),
                              (600, "settled replay"), (675, "finalizing")):
            _, text, done = progress.snapshot(self.study, self.definition, now=now)
            self.assertIn(expected, text)
            self.assertIn("trial 1/2", text)
            self.assertFalse(done)
        self.assertIn("study ≥10m15s", progress.snapshot(self.study, self.definition, now=600)[1])

    def test_eta_uses_previous_trials_and_failure_is_terminal(self):
        (self.attempt/"outcome.json").write_text(json.dumps(
            dict(eligible=True, finished_at="1970-01-01T00:11:30Z")))
        second = self.study/"attempts/1/flink_daily/1"
        second.mkdir(parents=True)
        (second/"manifest.json").write_text(json.dumps(dict(started_at="1970-01-01T00:11:30Z")))
        _, text, done = progress.snapshot(self.study, self.definition, now=720)
        self.assertIn("trial 2/2", text)
        self.assertIn("study ~11m00s", text)
        self.assertFalse(done)
        (second/"outcome.json").write_text(json.dumps(dict(eligible=False, status="failed", reason="scan")))
        _, text, done = progress.snapshot(self.study, self.definition, now=720)
        self.assertTrue(done)
        self.assertIn("failed · scan", text)

    def test_legacy_live_and_history_timelines(self):
        self.definition["trials"] = self.definition["trials"][:1]
        cfg = self.definition["configs"]["query_time"]
        del cfg["timing"]["ingest_s"]
        path = self.attempt / "phases.jsonl"
        for mode, marker, name in [("live", "measure", "concurrent queries"), ("history", "read", "reading")]:
            cfg["input"]["mode"] = mode
            path.write_text(json.dumps(dict(phase=marker, time_ns=100*10**9))+"\n")
            _, text, done = progress.snapshot(self.study, self.definition, now=160)
            self.assertFalse(done)
            self.assertIn(name, text)
            self.assertIn("2m00s left", text)
        (self.attempt/"outcome.json").write_text(json.dumps(
            dict(eligible=True, finished_at="1970-01-01T00:11:30Z")))
        self.assertTrue(progress.snapshot(self.study, self.definition, now=700)[2])

    def test_phase_totals_and_offline_snapshot_integrity(self):
        def fetch(url, **kwargs):
            if "/dashboards/" in url:
                return dict(dashboard=dict(uid="starrocks-usage", panels=[
                    dict(title="StarRocks CPU · selected range", targets=[
                        dict(expr='increase(cpu{usage_workspace="$workspace"}[$__range])', instant=True, refId="A")]),
                    dict(title="CPU by engine", targets=[
                        dict(expr='rate(cpu{usage_workspace="$workspace"}[20s])', legendFormat="StarRocks", refId="B")])]))
            self.assertIn(self.manifest["workspace"], kwargs["query"])
            if "time" in kwargs:
                self.assertNotIn("$__range", kwargs["query"])
                result = [dict(metric={}, value=[kwargs["time"], "20"])]
            else:
                result = [dict(metric={}, values=[[239, "10"], [240, "2.1"], [244, "NaN"], [420, "8"]])]
            return dict(status="success", data=dict(result=result))
        with patch.object(grafana, "fetch", side_effect=fetch):
            grafana.archive_attempt(self.attempt)
        summary = grafana.summarize(grafana.load_snapshot(self.attempt))
        self.assertEqual(20, summary["starrocks_cpu_s"])
        self.assertEqual(2.1, summary["starrocks_peak_cores"])
        path = next((self.study/"grafana").glob("*.gz"))
        path.write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "checksum"):
            grafana.load_snapshot(self.attempt)


if __name__ == "__main__":
    unittest.main()
