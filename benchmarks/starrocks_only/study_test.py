import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from benchmarks.starrocks_only import archive, planning, progress, stack, stream_load


class StudyTest(unittest.TestCase):
    def setUp(self):
        self.fixture = planning.fixture()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_preview_sizes_and_rotation(self):
        entry = planning.read(planning.DEFAULT)
        self.assertEqual(16, entry["trial_count"])
        for i, name in enumerate(entry["config"]["strategies"]):
            self.assertEqual(name, entry["trials"][4 * i]["variant"])
        sizes = entry["sizing"]
        self.assertEqual(
            (2157000, 90000, 4314000, 360000, 4674000, 36, 18000),
            tuple(
                sizes[k]
                for k in (
                    "hourly_rows",
                    "daily_rows",
                    "seed_events",
                    "live_events",
                    "final_events",
                    "live_batches",
                    "mixed_requests",
                )
            ),
        )
        more = planning.resolve({"history": {"users_per_organization": 1000}})
        self.assertEqual(more["sizing"]["hourly_rows"], 21570000)
        year = planning.resolve({"history": {"days": 365}, "reads": {"days": 365}})
        self.assertEqual(year["sizing"]["hourly_rows"], 26277000)
        self.assertEqual(
            next(planning.trace(year["config"]))["params"]["end_ms"],
            next(planning.trace(entry["config"]))["params"]["end_ms"],
        )
        self.assertEqual(list(planning.trace(more["config"])), list(planning.trace(entry["config"])))

    def test_calibration_keeps_the_history_and_offer_but_shortens_timing(self):
        main = planning.read(planning.DEFAULT, 1)
        test = planning.calibration(planning.DEFAULT)
        self.assertEqual(["query_time"], list(test["configs"]))
        self.assertEqual([dict(block=1, variant="query_time")], test["trials"])
        for field in ("history", "population", "starrocks", "reads", "live"):
            self.assertEqual(main["config"][field], test["config"][field])
        self.assertEqual(90, test["sizing"]["timed_floor_s"])
        self.assertEqual(3000, len(list(planning.trace(test["config"]))))

    def test_reject_bad_config(self):
        for settings in (
            {"profile": "local-flink"},
            {"history": {"days": 2}},
            {"history": {"users_per_organization": 2}},
            {"reads": {"qps": False}},
            {"unknown": 22},
            {"timing": {"warmup_s": 3600}},
            {"timing": {"mixed_s": 5}},
            {"strategies": ["query_time", "query_time"]},
            {"strategies": ["query_time", "flink_daily"]},
            {"live": {"batch_s": 7}},
            {"starrocks": {"replicas": 2}},
            {"reads": {"projection": "wide"}},
        ):
            with self.subTest(settings=settings), self.assertRaises(ValueError):
                planning.resolve(settings)
        path = self.root / "duplicate.yaml"
        path.write_text("blocks: 4\nblocks: 2\n")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            planning.read(path)
        with patch.dict("os.environ", USAGE_GRAFANA="0"):
            self.assertFalse(planning.resolve({})["config"]["grafana"])

    def test_timed_and_seed_bundles_are_stable(self):
        cfg = self.fixture["configs"]["explicit_daily"]
        state = dict(db="sr02_0123456789abcdef", ports={"be": 19040})
        file = dict(
            day="2026-01-01",
            plain_bytes=500,
            rows=2,
            event_count=4,
            path="a.csv.gz",
            plain_sha256="abc",
            sha256="def",
        )
        seed = dict(hourly=[file] * 2 + [dict(file, day="2026-01-02")], daily=[file] * 3)
        loads = stream_load.plan(state, cfg, seed, False)["loads"]
        self.assertEqual([r["rows"] for r in loads], [4, 2, 6])
        self.assertEqual(len(set(r["label"] for r in loads)), 3)
        live = dict(
            batches=[dict(hourly=file, daily=file, release_s=(i + 1) * 2, sequence=i) for i in range(9)]
        )
        jobs = stream_load.plan(state, cfg, live, True)["loads"]
        self.assertEqual(jobs, stream_load.plan(state, cfg, live, True)["loads"])
        self.assertEqual(len(jobs), 18)
        for i, stage in enumerate(["warmup"] * 2 + ["ingest"] * 3 + ["measure"] * 4):
            pair = jobs[2 * i : 2 * i + 2]
            self.assertEqual([j["grain"] for j in pair], ["hourly", "daily"])
            self.assertEqual({j["release_ms"] for j in pair}, {(i + 1) * 2000})
            self.assertEqual({j["phase"] for j in pair}, {stage})
        for name, other in self.fixture["configs"].items():
            if name != "explicit_daily":
                self.assertEqual(jobs[::2], stream_load.plan(state, other, live, True)["loads"])
        with self.assertRaises(ValueError):
            list(stream_load.bundles([dict(file, plain_bytes=stream_load.LIMIT + 1)], "daily"))

    def test_receipt_is_per_destination_and_requires_real_row_counts(self):
        req = dict(
            grain="hourly", sequence=0, bytes=120, rows=3, logical_count=42, label="a", phase="measure"
        )
        daily = req | dict(grain="daily", label="b")

        def confirmed(j):
            return j | dict(
                status="Success",
                response=dict(
                    Label=j["label"],
                    TxnId=14,
                    NumberTotalRows=3,
                    NumberLoadedRows=3,
                    NumberUnselectedRows=0,
                    NumberFilteredRows=0,
                ),
            )

        first, second = confirmed(req), confirmed(daily)
        stream_load.check_receipts([req, daily], [second, first])
        for bad in (
            [first],
            [first, first],
            [first, second | {"status": "Label Already Exists"}],
            [first, second | dict(response=second["response"] | dict(NumberFilteredRows=1))],
        ):
            with self.assertRaises(ValueError):
                stream_load.check_receipts([req, daily], bad)

    def test_scoped_teardown_and_progress(self):
        owner = self.root / "owner.json"
        archive.write(owner, {"workspace": "streaming-playground-dev", "db": "other"})
        with patch.object(stack, "compose") as docker:
            with self.assertRaises(RuntimeError):
                stack.cleanup(self.root)
            docker.assert_not_called()
        archive.write(self.root / "resolved.json", self.fixture)
        folder = self.root / "attempts/1" / self.fixture["trials"][0]["variant"] / "1"
        folder.mkdir(parents=True)
        archive.write(folder / "manifest.json", dict(started_at="1970-01-01T00:00:00Z"))
        (folder / "phases.jsonl").write_text(
            json.dumps({"phase": "measure", "time_ns": 10**9}) + '\n{"phase":'
        )
        text, done = progress.snapshot(self.root, now=3)
        self.assertIn("trial 1/4", text)
        self.assertIn("0m06s left", text)
        self.assertFalse(done)
        archive.write(folder / "outcome.json", dict(eligible=False, reason="fixture error"))
        self.assertTrue(progress.snapshot(self.root, 5)[1])

    def test_modified_inputs_and_changed_images_rejected(self):
        d = self.fixture
        (self.root / "inputs").mkdir()
        (self.root / "inputs/trace.jsonl").write_text("{}\n")
        d.update(inputs=archive.inputs(self.root), history={"id": "h"}, live={"id": "l"})
        archive.write(self.root / "resolved.json", d)
        sha = archive.digest(self.root / "resolved.json")
        (self.root / "resolved.sha256").write_text(sha)
        for cell in d["trials"]:
            folder = self.root / "attempts/1" / cell["variant"] / "1"
            folder.mkdir(parents=True)
            image = "changed" if cell["variant"] == "async_mv" else "fixed"
            archive.write(
                folder / "manifest.json",
                dict(
                    cell,
                    attempt=1,
                    study=self.root.name,
                    definition=sha,
                    history="h",
                    live="l",
                    runtime={"container": {"image": image}},
                ),
            )
            archive.write(folder / "verification.json", dict(days={}))
            archive.seal(folder, cell, 1, "")
        with patch.object(archive, "check_measurements"):
            selected, blocks, _ = archive.select(self.root)
            self.assertEqual(len(selected), 4)
            self.assertFalse(blocks[0]["eligible"])
            (folder / "verification.json").write_text("{}")
            selected, blocks, issues = archive.select(self.root)
            self.assertEqual(len(selected), 3)
            self.assertIn("checksum", issues[0])
        (self.root / "inputs/trace.jsonl").write_text("tampered")
        with self.assertRaisesRegex(ValueError, "checksum"):
            archive.definition(self.root)


if __name__ == "__main__":
    unittest.main()
