import json
import unittest
from unittest.mock import patch

from benchmarks.starrocks_only import archive, layouts, planning, snapshot, stack, stream_load, truth

DAY = "2026-01-30"


class SnapshotTest(unittest.TestCase):
    def setUp(self):
        self.cfg = planning.fixture()["configs"]["query_time"]
        self.seed = dict(
            id="x",
            event_count=2,
            hourly_rows=1,
            daily_rows=1,
            hourly=[dict(day=DAY)],
            daily=[dict(day=DAY)],
        )
        self.proof = dict(
            ok=True,
            event_count=2,
            hourly_rows=1,
            daily_rows=1,
            days={DAY: {"hourly": {"rows": 1}, "daily": {"rows": 1}}},
            versions={DAY: {layouts.HOURLY: ["11", "2"]}},
            rescanned=[DAY],
        )
        self.ref = dict(
            history="x",
            proof_sha256=archive.fingerprint(self.proof),
            key="a" * 64,
            image="sha256:" + "b" * 64,
            tag="sr02-seed:" + "a" * 64 + "-0123456789abcdef",
            db="sr02_0123456789abcdef",
        )

    def test_key_follows_data_and_layout_but_not_reads(self):
        key = snapshot.identity(self.cfg, self.seed, "base")
        other = self.cfg | dict(strategy="async_mv", reads=dict(qps=50))
        self.assertEqual(key, snapshot.identity(other, self.seed, "base"))
        self.assertNotEqual(key, snapshot.identity(other, self.seed, "new"))
        self.assertNotEqual(key, snapshot.identity(other, self.seed | dict(id="y"), "base"))
        self.assertNotEqual(
            key,
            snapshot.identity(
                other | dict(starrocks=self.cfg["starrocks"] | dict(buckets=4)), self.seed, "base"
            ),
        )

    def test_only_complete_verified_image(self):
        snapshot.validate(self.ref, self.proof, self.seed)
        for change in (dict(ok=False), dict(versions={}), dict(rescanned=[]), dict(hourly_rows=2)):
            bad = self.proof | change
            with self.subTest(change=change), self.assertRaises(ValueError):
                snapshot.validate(self.ref | dict(proof_sha256=archive.fingerprint(bad)), bad, self.seed)
        with self.assertRaisesRegex(ValueError, "evidence"):
            snapshot.validate(self.ref | dict(proof_sha256="changed"), self.proof, self.seed)
        with (
            patch.object(snapshot, "_image", return_value="wrong"),
            self.assertRaisesRegex(ValueError, "identity"),
        ):
            snapshot.check_image(self.ref)

    @patch.object(stack, "inspect", return_value={})
    @patch.object(stack, "compose")
    @patch.object(stack, "docker")
    def test_never_capture_mounted_or_unclean_data(self, docker, *_):
        for mounts, code in ((["volume"], 0), ([], 137)):
            docker.return_value = json.dumps(
                [dict(Mounts=mounts, State=dict(Status="exited", ExitCode=code, OOMKilled=False))]
            )
            with self.assertRaisesRegex(RuntimeError, "cleanly stopped"):
                snapshot._freeze(dict(inventory={}, container="builder"), self.ref["tag"])
        self.assertEqual(["inspect", "inspect"], [c.args[0] for c in docker.call_args_list])

    def test_restore_rejects_drift_including_same_count_updates(self):
        for versions in ({}, {DAY: {layouts.HOURLY: ["11", "3"]}}, {DAY: {layouts.HOURLY: ["12", "2"]}}):
            with (
                patch.object(layouts, "partition_versions", return_value=versions),
                self.assertRaises(truth.Mismatch),
            ):
                truth.verify(None, "db", self.cfg, self.seed, seed=self.proof, restored=True)

    def test_all_new_daily_results_rechecked(self):
        for strategy in layouts.INDEX:
            cfg = self.cfg | dict(strategy=strategy)
            with (
                patch.object(layouts, "partition_versions", return_value=self.proof["versions"]),
                patch.object(layouts, "count", return_value=2),
                patch.object(truth, "_compare", return_value={"rows": 1}) as compare,
            ):
                result = truth.verify(None, "db", cfg, self.seed, seed=self.proof, restored=True)
                self.assertEqual(result["days"], self.proof["days"])
                self.assertEqual(
                    [c.args[3] for c in compare.call_args_list],
                    [] if strategy == "query_time" else ["daily"],
                )

    def test_preload_skip_is_hourly_only(self):
        state = dict(db=self.ref["db"], ports={"be": 8040})
        item = dict(day=DAY, plain_bytes=123, rows=1, event_count=2, path="a", sha256="a", plain_sha256="b")
        seed = dict(hourly=[item], daily=[item])
        for strategy in layouts.INDEX:
            cfg = self.cfg | dict(strategy=strategy)
            jobs = stream_load.plan(state, cfg, seed, False, restored=True)["loads"]
            self.assertEqual([j["grain"] for j in jobs], ["daily"] if strategy == "explicit_daily" else [])
            with self.assertRaisesRegex(ValueError, "live"):
                stream_load.plan(state, cfg, seed, True, restored=True)


if __name__ == "__main__":
    unittest.main()
