import gzip
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from benchmarks.starrocks_only import recording as r


def sources():
    return {
        "fe": ("fe", {"score": 9}),
        "be": ("be", {"open_loads": 0, "compaction_bytes": 123, "disk_bytes": 400}),
        "process": (
            "proc",
            {
                "fe_cpu_s": 10,
                "be_cpu_s": 12,
                "fe_memory": 420,
                "be_memory": 120,
                "fe_pid": 20,
                "be_pid": 22,
            },
        ),
    }


class RecordingTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.cfg = {"timing": dict(ingest_s=10, mixed_s=10, replay_s=10), "sample_s": 5}

    def test_extract_engine_processes_and_sum_compaction_types(self):
        def line(pid, name, user, system, pages):
            return f"{pid} ({name}) " + "0 " * 11 + f"{user} {system} " + "0 " * 8 + str(pages)

        parsed = r._process(
            "100\n4096\n" + line(5, "starrocks_be", 100, 50, 2) + "\n" + line(6, "java", 800, 100, 7)
        )
        self.assertEqual(parsed["be_cpu_s"], 1.5)
        self.assertEqual(parsed["fe_memory"], 28672)
        text = (
            'starrocks_be_compaction_bytes_total{type="base"} 12\n'
            'starrocks_be_compaction_bytes_total{type="cumulative"} 10\n'
            "starrocks_be_stream_load_pipe_count 1\n"
        )
        self.assertEqual(r._prometheus("be", text), dict(compaction_bytes=22, open_loads=1))

    def test_stability_gate_resets_on_writes_and_active_load(self):
        rows = sources()
        writes = iter((10, 11, 11, 11, 11))
        checks = iter((True, True, False, True, True))

        def fetch(_, key):
            if key == "be":
                return "be", rows["be"][1] | {"compaction_bytes": next(writes)}
            return rows[key]

        with patch.object(r, "_fetch", side_effect=fetch), patch.object(r.time, "sleep"):
            result = r.stabilize({"fixture": True}, idle=lambda: next(checks), folder=self.path)
        self.assertEqual(result["consecutive"], 2)
        self.assertEqual(5, len((self.path / "stabilization.jsonl").read_text().splitlines()))

    def test_recorder_keeps_boundary_counters_without_live_monitoring(self):
        with patch.object(r, "_fetch", side_effect=lambda state, source: sources()[source]):
            rec = r.Recorder({}, self.path, self.cfg).start()
            for phase in ("ingest", "measure", "settled", "end"):
                rec.mark(phase)
            rec.stop()
        rows = r.samples(self.path)
        self.assertEqual(len(rows), 6)
        self.assertEqual(rows[1]["time_ns"], rows[2]["time_ns"])
        self.assertEqual(rows[1]["boundary"], "end")
        self.assertEqual(rows[2]["boundary"], "start")
        self.assertFalse(r.export({}, self.path, self.cfg)["enabled"])
        with self.assertRaisesRegex(ValueError, "Inadequate"):
            r.validate(self.path, self.cfg)

    def test_late_boundary_reuses_periodic_tick(self):
        rec = r.Recorder({}, self.path, self.cfg)
        rec.origin = rec.origin_ns = 0
        ticks = [("measure", 0), r.Empty(), ("end", 5)]
        series = io.StringIO()
        with (
            patch.object(rec.queue, "get", side_effect=ticks),
            patch.object(r.time, "sleep"),
            patch.object(rec, "_capture", side_effect=lambda _, t: {"scheduled_ms": t}) as capture,
        ):
            rec._sample(None, io.StringIO(), series)
        self.assertEqual(capture.call_count, 2)
        self.assertEqual(
            [json.loads(s)["boundary"] for s in series.getvalue().splitlines()], ["start", "end"]
        )

    def test_missing_raw_samples_counter_reset_and_coverage_tampering(self):
        root = self.path / "metrics"
        (root / "raw").mkdir(parents=True)
        with gzip.open(root / "series.jsonl.gz", "wt") as out:
            for phase in ("ingest", "measure", "settled"):
                for i in range(3):
                    row = dict(
                        phase=phase,
                        elapsed_ms=i * 5000,
                        scheduled_ms=i * 5000,
                        time_ns=f"{phase}-{i}",
                        boundary=("start", None, "end")[i],
                    )
                    for key, (source, metrics) in sources().items():
                        row.update(metrics)
                        (root / "raw" / f"{key}-{row['time_ns']}.gz").write_bytes(
                            gzip.compress(source.encode())
                        )
                    print(json.dumps(row), file=out)
        data = r.coverage(self.path, self.cfg)
        (root / "coverage.json").write_text(json.dumps(data))
        self.assertTrue(r.validate(self.path, self.cfg)["ok"])
        rows = r.samples(self.path)
        rows[1]["fe_cpu_s"] = 0
        with patch.object(r, "samples", return_value=rows):
            self.assertTrue(r.coverage(self.path, self.cfg)["series"][2]["reset"])
        (root / "raw" / "fe-settled-1.gz").unlink()
        with self.assertRaisesRegex(ValueError, "differs"):
            r.validate(self.path, self.cfg)

    def test_grafana_export_splits_by_phase_and_preserves_missing_data(self):
        (self.path / "phases.jsonl").write_text(
            "".join(
                json.dumps(dict(phase=p, time_ns=t * 10**9)) + "\n"
                for p, t in (("ingest", 100), ("measure", 110), ("end", 115))
            )
        )

        def get(url, timeout):
            if "compaction" in url:
                raise OSError("missing")
            return io.BytesIO(
                json.dumps(
                    {
                        "status": "success",
                        "data": {"result": [{"metric": {}, "values": [[100, "12.5"], [110, "42"]]}]},
                    }
                ).encode()
            )

        with patch.object(r, "urlopen", side_effect=get):
            state = {"dashboard": "here", "ports": {"grafana": 13031}, "workspace": "sr02-abc"}
            result = r.export(state, self.path, self.cfg)
        self.assertTrue(result["missing"])
        snapshots = json.loads((self.path / "grafana/ingest.json").read_text())
        self.assertEqual(snapshots["CPU usage by process"][0]["values"], [[100, "12.5"]])
        self.assertIn("sr02-abc", (self.path / "grafana/queries.json").read_text())


if __name__ == "__main__":
    unittest.main()
