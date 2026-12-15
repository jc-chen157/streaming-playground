import csv
import gzip
import json
from pathlib import Path
import tempfile
import unittest
from benchmarks.starrocks_only import report


def _save(path, body):
    path.write_text(json.dumps(body))


def _rows(path, rows):
    path.write_text("".join(json.dumps(r) + "\n" for r in rows))


class ReportTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        names = ("query_time", "explicit_daily")
        self.cells = [dict(block=1, variant=name) for name in names]
        self.cfg = dict(
            starrocks=dict(cpus=2, memory_gib=4),
            history=dict(days=2),
            reads=dict(days=2, clients=2, qps=3),
            blocks=1,
        )
        _save(
            self.root / "resolved.json",
            dict(
                study="<script>bad()</script>",
                configs={n: self.cfg for n in names},
                baseline="query_time",
                trials=self.cells,
                prepare_s=0.5,
                sql=dict(query_time=dict(meter="SELECT '<img>'")),
            ),
        )

    def _attempt(self, name, ms):
        path = self.root / "attempts/1" / name / "1"
        (path / "metrics").mkdir(parents=True)
        _save(path / "outcome.json", dict(eligible=True, status="complete", reason=""))
        _save(
            path / "manifest.json",
            dict(runtime=dict(storage=dict(daily_bytes=500, hourly_bytes=300), drain_s=4, client_cpu_s=2)),
        )
        _rows(
            path / "phases.jsonl",
            [
                dict(phase=p, time_ns=t * 10**9)
                for p, t in (("ingest", 0), ("measure", 10), ("settled", 20), ("end", 30))
            ],
        )
        _rows(
            path / "queries.jsonl",
            [
                dict(
                    phase=p,
                    elapsed_ns=n * 10**6,
                    queue_ns=10**6,
                    started_ns=0,
                    rows=2,
                    scan="usage",
                    scan_bytes=4000,
                    cpu_ns=5500,
                )
                for p, n in (("measure", ms), ("settled", 9))
            ],
        )
        _rows(
            path / "probes.jsonl",
            [
                dict(
                    phase="measure",
                    probe_ms=8000,
                    hourly_probe_ms=5000,
                    hourly_release_ms=1000,
                    daily_release_ms=4000,
                )
            ],
        )
        grains = ["hourly", "daily"] if name == "explicit_daily" else ["hourly"]
        _rows(
            path / "loads.jsonl",
            [
                dict(
                    phase="ingest",
                    grain=g,
                    elapsed_ns=3 * 10**6,
                    queue_depth=1,
                    rows=8,
                    logical_count=20,
                    bytes=100,
                )
                for g in grains
            ],
        )
        with gzip.open(path / "metrics/series.jsonl.gz", "wt") as out:
            for t in (0, 5, 10):
                point = dict(
                    phase="ingest",
                    elapsed_ms=t * 1000,
                    fe_cpu_s=1 + t * 0.5,
                    be_cpu_s=1 + t,
                    boundary="start" if not t else None,
                )
                print(json.dumps(point), file=out)
        (path / "grafana").mkdir()
        _save(
            path / "grafana/measure.json", {"CPU": [dict(metric={"component": "FE"}, values=[[1, "2.2"]])]}
        )

    def test_study_emits_each_config_and_scores_only_completed_blocks(self):
        self._attempt("query_time", 20)
        self._attempt("explicit_daily", 12)
        _save(self.root / "selection.json", [dict(c, attempt=1) for c in self.cells])
        _save(self.root / "pairs.json", [dict(block=1, eligible=True, reason="")])
        page = report.generate(self.root)
        comparison = page.read_text()
        self.assertIn("config-query_time.html", comparison)
        self.assertIn("Freshness budgets", comparison)
        self.assertNotIn("<script>", comparison)
        html = page.with_name("config-query_time.html").read_text()
        self.assertIn("SELECT &#x27;&lt;img&gt;", html)
        self.assertIn("<polyline", html)
        with page.with_name("phase_metrics.csv").open() as stream:
            entries = list(csv.DictReader(stream))
        daily = {e["phase"]: e for e in entries if e["variant"] == "explicit_daily"}
        self.assertEqual(daily["ingest"]["observations"], "20")
        self.assertEqual(daily["ingest"]["load_rows"], "16")
        self.assertEqual(float(daily["ingest"]["cpu_s_per_million"]), 750000)
        self.assertEqual(float(daily["measure"]["one_side_visible_p95_ms"]), 3000)
        self.assertEqual(float(daily["measure"]["query_p95_ms"]), 12)
        self.assertEqual(float(daily["settled"]["query_p95_ms"]), 9)
        self.assertIn("-40.0", page.with_name("pairs.csv").read_text())
        self.assertIn("FE", page.with_name("grafana.csv").read_text())
        self.assertEqual(report.generate(self.root).read_text(), comparison)
        _save(self.root / "pairs.json", [dict(block=1, eligible=False, reason="Image mismatch")])
        page = report.generate(self.root)
        self.assertIn("Image mismatch", page.read_text())
        self.assertNotIn("-40.0", page.with_name("pairs.csv").read_text())

    def test_partial_attempt_and_unstarted_strategy_still_have_reports(self):
        self._attempt("query_time", 20)
        attempt = self.root / "attempts/1/query_time/1"
        _save(attempt / "outcome.json", dict(eligible=False, status="failed", reason="Timeout"))
        (attempt / "queries.jsonl").write_text("{")
        page = report.generate(self.root)
        self.assertIn("No complete matched blocks", page.read_text())
        self.assertIn("Timeout", page.with_name("config-query_time.html").read_text())
        self.assertIn("Not attempted", page.with_name("config-explicit_daily.html").read_text())

    def test_concurrency_excludes_missed_requests_and_adjacent_times(self):
        stats = report._reads(
            [dict(started_ns=t, elapsed_ns=10, queue_ns=100) for t in (0, 5, 10)] + [dict(missed=True)], 1
        )
        self.assertEqual(stats["misses"], 1)
        self.assertEqual(stats["peak_concurrency"], 2)
        self.assertEqual(stats["qps"], 3)
        self.assertEqual(stats["total_p95_ms"], 0.00011)


if __name__ == "__main__":
    unittest.main()
