import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

from benchmarks.starrocks import daily_runtime, recording, stack
from benchmarks.starrocks.experiments.user_daily_strategy import Experiment, FlinkPlan, ID, trace
from benchmarks.starrocks.runner import cli
from benchmarks.starrocks.runner.resolve import resolve, ROOT


class DailyTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)

    def test_registered_defaults_and_file_resolve_identically(self):
        definition = Experiment().resolve()
        example = ROOT / "experiments/user-daily-strategy.yaml"
        self.assertEqual(definition, resolve(example.read_text()))
        self.assertEqual(16, definition["trial_count"])
        for index, name in enumerate(definition["configs"]):
            cfg = definition["configs"][name]
            self.assertEqual(360000, cfg["events"])
            self.assertEqual(900, len(list(trace(cfg))))
            self.assertEqual(list(trace(cfg)), list(trace(definition["configs"]["query_time"])))
            self.assertEqual(name == "flink_daily", "--daily-output-topic" in FlinkPlan(**cfg["flink"]).args())
            self.assertEqual(name == "flink_daily", "load_usage_user_daily" in definition["ddl"][name])
            self.assertEqual(name == "async_mv", "mv" in definition["ddl"][name])
            self.assertEqual(name == "sync_rollup", "rollup" in definition["ddl"][name])
            self.assertEqual(name, definition["trials"][index * 4]["variant"])

    def test_cli_configuration_overrides_defaults_without_docker(self):
        config = self.folder / "settings.yaml"
        config.write_text("cpus: 2\nmemory_gib: 6\nqps: 2\nrate_eps: 50\nstrategies: [query_time, sync_rollup]\n")
        output = io.StringIO()
        with contextlib.redirect_stdout(output), patch.object(stack, "up") as start:
            self.assertEqual(0, cli.main(["plan", ID, "--config", str(config), "--blocks", "1"]))
            start.assert_not_called()
        plan = json.loads(output.getvalue())
        self.assertEqual(2, plan["trial_count"])
        cfg = plan["configs"]["sync_rollup"]
        self.assertEqual(18000, cfg["events"])
        self.assertEqual(360, len(list(trace(cfg))))
        self.assertEqual(dict(cpus=2, memory_gib=6), cfg["resources"])

    def test_reject_unknown_or_inconsistent_settings(self):
        for bad in (dict(strategies=["flink_daily", "async_mv"]), dict(strategies=["query_time"]*2),
                    dict(blocks=False), dict(refresh_s=0), dict(memory_gib=1), dict(qps=1.3),
                    dict(meters=["unknown"]), dict(feature_density=2), dict(measure_s=2, sample_s=5),
                    dict(heap_gib=4), dict(parallelism=10)):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                resolve(yaml.safe_dump(dict(experiment=ID, **bad)))

    def test_recording_endpoints_are_independent_of_live_dashboard(self):
        cfg = Experiment().resolve()["configs"]["flink_daily"]
        with patch.object(stack, "ROOT", self.folder), patch.dict("os.environ", USAGE_GRAFANA="0"), \
                patch.object(stack, "http", return_value=[]), patch.object(stack.subprocess, "run") as run:
            state = stack.up("test", "local-flink", daily=cfg)
            self.assertFalse(state["telemetry"])
            build, launch = (call.args[0] for call in run.call_args_list)
            self.assertIn("usage-daily-build", build)
            self.assertNotIn("usage-daily-build", launch)
            self.assertIn(state["project"], launch)
            self.assertIn("compose.daily.yaml", run.call_args.args[0])
            env = run.call_args.kwargs["env"]
            self.assertEqual("4", env["DAILY_CPUS"])
            self.assertEqual("2048", env["DAILY_FE_MB"])
            self.assertEqual(stack.DAILY, env["DAILY_TOPIC"])
            self.assertIn("9249", env["USAGE_FLINK_REPORTER"])
            self.assertIn("USAGE_JMX_PORT", env)
            self.assertNotIn("compose.telemetry.yaml", run.call_args.args[0])

    def test_container_stats_and_oom(self):
        stats = ("==cpu.stat\nusage_usec 3000000\nthrottled_usec 300\n==memory.current\n12\n"
                 "==memory.events\noom 0\noom_kill 0\n==io.stat\n1:2 rbytes=10 wbytes=23\n")
        self.assertEqual(3, recording.cgroup(stats)["cpu_time"][0])
        self.assertEqual(10, recording.cgroup(stats)["read_bytes"][0])
        with self.assertRaisesRegex(RuntimeError, "memory"):
            recording.cgroup(stats.replace("oom 0", "oom 1"))

    def test_coverage_requires_each_source_boundaries_and_monotonic_counters(self):
        cfg = Experiment(ingest_s=10, measure_s=10).resolve()["configs"]["flink_daily"]
        points = [dict(phase=phase, elapsed_ms=t, source=s, metric=m, value=t)
                  for phase in ("ingest", "measure", "settled") for s, m in recording.required(cfg)
                  for t in (0, 5000, 10000)]
        self.assertTrue(recording.coverage(cfg, points)["ok"])
        for missing in ("taskmanager", "tm", "pipeline"):
            self.assertFalse(recording.coverage(cfg, [r for r in points if r["source"] != missing])["ok"])
        self.assertFalse(recording.coverage(cfg, points[1:])["ok"])
        points[1]["value"] = 12000
        self.assertFalse(recording.coverage(cfg, points)["ok"])

    def test_daily_archive_round_trip_with_no_services(self):
        import gzip
        from benchmarks.starrocks.runner import capabilities, evidence

        class FakeRuntime:
            def cleanup(self, workspace):
                pass

            def run_trial(self, cfg, folder):
                study = Path(cfg["inputs_dir"])
                attempts.append(cfg["daily_strategy"])
                trace_file = study / "trace.jsonl"
                slots = list(recording._lines(trace_file))
                target = recording.daily_sql.INDEX[cfg["daily_strategy"]]
                self_check(study / "job.jar")
                with (folder / "queries.jsonl").open("x") as log:
                    for phase in ("measure", "settled"):
                        for slot in slots:
                            print(json.dumps(slot | dict(phase=phase, elapsed_ns=2500000, rows=3,
                                                        scan=target)), file=log)
                with (folder / "probes.jsonl").open("x") as probes:
                    for seq in range(1, cfg["events"], 2):
                        print(json.dumps(dict(phase="measure", meter=f"probe_{seq}", probe_ms=50,
                                              hourly_probe_ms=40)), file=probes)
                (folder / "samples.jsonl").write_bytes((folder / "probes.jsonl").read_bytes())
                metrics = folder / "metrics"
                metrics.mkdir()
                points = [dict(phase=phase, elapsed_ms=t, source=s, metric=m, value=t)
                          for phase in ("ingest", "measure", "settled") for s, m in recording.required(cfg)
                          for t in (0, 5000, 10000)]
                with gzip.open(metrics / "series.jsonl.gz", "wt") as stream:
                    for point in points:
                        print(json.dumps(point), file=stream)
                evidence.write(metrics / "coverage.json", recording.coverage(cfg, points))
                return dict(verification={"ok": True}, trace_digest=evidence.sha(trace_file),
                            business_digest="same", containers={"starrocks": dict(image="pinned", cpus=4, memory=8)})

        def self_check(jar):
            self.assertEqual(jar.read_bytes(), b"test artifact")

        def qualify(resources):
            capabilities.qualify("local-flink", {"read_committed": True, "dual_output": {"ok": True}})

        def invoke(*args):
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                self.assertEqual(0, cli.main(list(args), runtime=FakeRuntime()), err.getvalue())
            return out.getvalue().strip()

        attempts = []
        jar = self.folder / "test.jar"
        jar.write_bytes(b"test artifact")
        config = self.folder / "daily.yaml"
        config.write_text("experiment: user-daily-strategy\ningest_s: 10\nmeasure_s: 10\nrate_eps: 2\n")
        with patch.dict("os.environ", USAGE_RESULTS_DIR=str(self.folder)), \
                patch("benchmarks.starrocks.checks.qualify_daily", side_effect=qualify) as check, \
                patch("benchmarks.starrocks.build.artifact", return_value=jar) as build:
            comparison = Path(invoke("run", str(config), "--blocks", "1", "--study", "daily"))
            self.assertEqual(4, len(attempts))
            check.assert_called_once_with(dict(cpus=4, memory_gib=8))
            build.assert_called_once()
            self.assertEqual(4, len(list(comparison.parent.glob("config-*.html"))))
            self.assertIn("one complete block", comparison.read_text())
            self.assertEqual(len(json.loads(invoke("verify", "daily"))["pairs"]), 3)
            regenerated = Path(invoke("report", "daily"))
            self.assertEqual(comparison.read_bytes(), regenerated.read_bytes())
            invoke("repeat", "daily", "--study", "next")
            self.assertEqual(8, len(attempts))
            build.assert_called_once()
            invoke("compare", "daily", "next")

    def test_profile_units_match_local_starrocks(self):
        values = daily_runtime._profile(" - RawRowsRead: 16\n - BytesRead: 4.5 KB\n - QueryCumulativeCpuTime: 16.382ms")
        self.assertEqual(16, values["scan_rows"])
        self.assertEqual(4608, values["scan_bytes"])
        self.assertEqual(16382000, values["cpu_ns"])

    def test_non_divisible_phases_and_dynamic_replay_boundary(self):
        import threading
        import time
        clock = daily_runtime.Timeline(self.folder, dict(sample_s=5, warmup_s=9, ingest_s=12, measure_s=11),
                                       time.time_ns() - 120_000_000_000)
        ticks = clock.ticks(threading.Event())
        self.assertEqual([0, 5, 9, 14, 19, 21, 26, 31, 32], [next(ticks)[1] for _ in range(9)])
        clock.mark("verify", 34)
        clock.mark("settled", 37)
        clock.mark("end", 48)
        self.assertEqual([("verify", 34), ("settled", 37), ("settled", 42), ("settled", 47), ("end", 48)],
                         list(ticks))


if __name__ == "__main__":
    unittest.main()
