import gzip
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from benchmarks.starrocks_only import (
    history,
    layouts,
    planning,
    stream_load,
    ten_minute,
    truth,
    upsert_seed,
)


class UpsertTest(unittest.TestCase):
    def setUp(self):
        self.cfg = planning.fixture()["config"] | dict(strategy="explicit_daily", write_mode="upsert")
        self.cfg["live"]["batch_s"] = 300
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.day = "2026-01-30"

    def file(self, name, values, grain):
        path = self.root / (name + ".csv.gz")
        period = [self.day, self.day + " 23:00:00"] if grain == "hourly" else [self.day + " 00:00:00"]
        with gzip.open(path, "wt") as stream:
            for key, units, peak in values:
                line = [
                    1,
                    2,
                    key,
                    "api_requests",
                    *period,
                    123,
                    "ca",
                    "paid",
                    1,
                    units,
                    *([0] * (len(layouts.SUMS) - 2)),
                    peak,
                    3,
                    4,
                ]
                print(*line, sep=",", file=stream)
        return history._describe(self.root, name, self.day, len(values)) | dict(path=str(path))

    def test_rollover_and_prefix(self):
        seed = dict(daily=[self.file("seed", [(1, 100, 90), (2, 55, 55)], "daily")])
        trace = dict(batches=[], definition=dict(prior_day_fixture=False))
        for i, values in enumerate([[(1, 2, 2), (2, 3, 3)], [(1, 12, 12)], [(1, 1, 1), (2, 8, 8)]]):
            trace["batches"].append(
                dict(
                    sequence=i,
                    release_s=(i + 1) * 300,
                    event_count=len(values),
                    hourly=self.file("h" + str(i), values, "hourly"),
                    daily=self.file("d" + str(i), values, "daily"),
                )
            )
        snap = ten_minute.freeze(self.cfg, seed, trace, self.root / "out")
        last = snap["batches"][-1]
        self.assertEqual([1, 8], [r[1][1][1] for r in ten_minute._read_bucket(snap["ten_minute"][-1])])
        for grain, offset, expected in (
            ("hourly", 9, [(15, 12, 3), (11, 8, 3)]),
            ("daily", 8, [(115, 90, 3), (66, 55, 3)]),
        ):
            fields = [line.split(b",") for line in truth._lines(last[grain])]
            self.assertEqual(expected, [(int(r[offset + 1]), int(r[-4]), int(r[-1])) for r in fields])
        state = dict(db="test", ports={"be": 8040})
        job = stream_load.plan(state, self.cfg, snap, True)
        self.assertTrue(job["versioned"])
        self.assertTrue(all(c.endswith(",snapshot_version") for c in job["columns"].values()))
        with self.assertRaises(ValueError):
            stream_load.plan(state, self.cfg, trace, True)
        with self.assertRaises(ValueError):
            stream_load.plan(state, self.cfg | dict(write_mode="increment"), snap, True)

    def test_primary_key_and_guards(self):
        for grain in ("hourly", "daily"):
            sql = upsert_seed.ddl("preview", self.cfg, grain, [self.day])
            primary = next(line for line in sql.splitlines() if line.startswith("PRIMARY KEY"))
            self.assertIn("bucket_start", primary)
            self.assertNotIn("signup_region", primary)
            self.assertNotIn("snapshot_version", primary)
            self.assertNotIn("BIGINT SUM", sql)
            self.assertNotIn("BIGINT MAX", sql)
            self.assertEqual("usage_day" in primary, grain == "hourly")
        with self.assertRaises(ValueError):
            ten_minute._merge(((b"ca",), ()), ((b"us",), ()))
        with self.assertRaises(ValueError):
            ten_minute.store_buckets(self.cfg, dict(definition=dict(prior_day_fixture=True)), self.root)

    def test_java_trace_matches_raw_observations_after_rolling_over(self):
        cfg = self.cfg | dict(fixture=False, timing=dict(warmup_s=20, ingest_s=10, mixed_s=690))
        cfg["live"]["batch_s"] = 10
        seed = history.prepare(cfg, self.root / "seed")
        live = history.live(cfg, self.root / "live")
        absolute = ten_minute.freeze(cfg, seed, live, self.root / "frozen")
        increments = truth._fold(live)
        for grain, offset in (("hourly", 5), ("daily", 4)):

            def identity(line):
                fields = line.split(b",")
                return (*fields[:4], fields[offset])

            files = [f for f in seed[grain] if f["day"] == self.day]
            expected = list(truth._merge(files, increments[grain][self.day], grain))
            actual = {identity(line): line for f in files for line in truth._lines(f)}
            for batch in absolute["batches"]:
                for row in truth._lines(batch[grain]):
                    actual[identity(row)] = row.rsplit(b",", 1)[0]
            self.assertEqual(sorted(expected), sorted(actual.values()))


if __name__ == "__main__":
    unittest.main()
