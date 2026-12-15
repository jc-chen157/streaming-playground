"""Small real Java generator tests. No broker, database or HTTP writer is started."""

import gzip
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from benchmarks.starrocks_only import history, layouts, planning, truth


class HistoryTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.cfg = planning.fixture()["config"] | {"fixture": False}

    def seed(self, name="cache"):
        return history.prepare(self.cfg, self.root / name, progress=lambda _: None)

    def lines(self, entry):
        data = Path(entry["path"]).read_bytes()
        self.assertEqual(entry["sha256"], hashlib.sha256(data).hexdigest())
        plain = gzip.decompress(data)
        self.assertEqual(entry["plain_sha256"], hashlib.sha256(plain).hexdigest())
        self.assertEqual(entry["plain_bytes"], len(plain))
        self.assertTrue(plain.endswith(b"\n"))
        lines = plain.splitlines()
        self.assertEqual(len(lines), entry["rows"])
        return [line.decode().split(",") for line in lines]

    def test_history_row_order_rollups_and_meter_invariants(self):
        seed = self.seed()
        self.assertEqual((282, 12, 564), (seed["hourly_rows"], seed["daily_rows"], seed["event_count"]))
        self.assertEqual(["2026-01-29", "2026-01-30"], [item["day"] for item in seed["daily"]])
        for h, d in zip(seed["hourly"], seed["daily"], strict=True):
            hourly = self.lines(h)
            daily = self.lines(d)
            hours = 23 if h["day"] == "2026-01-30" else 24
            self.assertEqual(hours * len(daily), len(hourly))
            self.assertEqual(sorted(layouts.METERS), [row[3] for row in daily[:3]])
            for index, row in enumerate(daily):
                rows = hourly[index * hours : (index + 1) * hours]
                self.assertEqual(row[4], d["day"] + " 00:00:00")
                for hour, raw in enumerate(rows):
                    self.assertEqual(len(layouts.columns("hourly")), len(raw))
                    self.assertEqual((row[:4], row[5:8]), (raw[:4], raw[6:9]))
                    self.assertEqual([d["day"], f"{d['day']} {hour:02d}:00:00"], raw[4:6])
                values = dict(zip(layouts.MEASURES, map(int, row[8:]), strict=True))
                self.assertEqual(2 * hours, values["event_count"])
                categories = {
                    "api_requests": ("api_included_requests", "api_overage_requests"),
                    "storage_byte_seconds": (
                        "storage_included_byte_seconds",
                        "storage_overage_byte_seconds",
                    ),
                    "egress_bytes": ("transfer_public_bytes", "transfer_private_bytes"),
                }
                self.assertEqual(values["usage_units"], sum(values[c] for c in categories[row[3]]))
                for i, metric in enumerate(layouts.MEASURES):
                    combine = max if metric in layouts.PEAKS else sum
                    self.assertEqual(values[metric], combine(int(raw[9 + i]) for raw in rows), metric)
            self.assertEqual(
                h["logical_count"], sum(m["event_count"] for m in seed["day_totals"][h["day"]].values())
            )

    def test_worker_independence_overlap_and_verified_repair(self):
        seed = self.seed()
        self.cfg["history"]["load_workers"] = 1
        second = self.seed("fresh")
        self.assertEqual(seed["id"], second["id"])
        for grain in ("hourly", "daily"):
            self.assertEqual([s["sha256"] for s in seed[grain]], [s["sha256"] for s in second[grain]])
        with patch.object(history, "_build", side_effect=AssertionError("unexpected cache miss")):
            self.assertEqual(seed, self.seed())
        Path(seed["hourly"][0]["path"]).write_bytes(b"truncated gzip")
        self.assertEqual(seed, self.seed())
        self.lines(seed["hourly"][0])
        self.cfg["history"]["days"] += 1
        extended = self.seed()
        self.assertNotEqual(seed["id"], extended["id"])
        self.assertEqual(seed["hourly"], extended["hourly"][1:])

    def test_shard_reuse_across_population_and_partial_day_boundary(self):
        # Two-user slices exercise the 100-user production grouping without a large fixture.
        with patch.object(history, "SLICE", 2):
            original = self.seed()
            self.cfg["history"]["users_per_organization"] = 3
            grown = self.seed()
            self.assertEqual(original["daily"], grown["daily"][::2])
            self.cfg["history"]["end_utc"] = "2026-02-01T00:00:00Z"
            shifted = self.seed()
            self.assertEqual(grown["hourly"][2]["day"], shifted["hourly"][0]["day"])
            self.assertNotEqual(grown["hourly"][2]["shard"], shifted["hourly"][0]["shard"])

    def test_fixture_corrects_a_previous_day_without_moving_probes_or_adding_observations(self):
        fixture = history.live(self.cfg | {"fixture": True}, self.root)
        normal = history.live(self.cfg, self.root)
        self.assertNotEqual(normal["id"], fixture["id"])
        self.assertEqual(normal["event_count"], fixture["event_count"])
        first = fixture["batches"][0]
        self.assertEqual(first["probes"], normal["batches"][0]["probes"])
        self.assertEqual(["2026-01-29", "2026-01-30"], first["days"])
        expected = truth._fold({"batches": [first], "event_count": 8})
        for grain in ("hourly", "daily"):
            self.assertEqual(1, len(expected[grain]["2026-01-29"]))
            oracle = [row for day in first["days"] for row in truth._merge([], expected[grain][day], grain)]
            self.assertEqual(oracle, [",".join(row).encode() for row in self.lines(first[grain])])
            for a, b in zip(normal["batches"][1:], fixture["batches"][1:], strict=True):
                self.assertEqual(a[grain]["sha256"], b[grain]["sha256"])

    def test_live_batches_match_independent_typed_fold_and_frozen_probes(self):
        live = history.live(self.cfg, self.root)
        self.assertEqual(72, live["event_count"])
        self.assertEqual(9, len(live["batches"]))
        for seq, batch in enumerate(live["batches"]):
            self.assertEqual((seq, 2 * (seq + 1)), (batch["sequence"], batch["release_s"]))
            self.assertEqual(
                [f"probe_{2 * seq}", f"probe_{2 * seq + 1}"], [p["meter_id"] for p in batch["probes"]]
            )
            self.assertEqual([2 * seq, 2 * seq + 1], [p["scheduled_s"] for p in batch["probes"]])
            expected = truth._fold({"batches": [batch], "event_count": 8})
            for grain in ("hourly", "daily"):
                lines = self.lines(batch[grain])
                oracle = truth._merge([], expected[grain]["2026-01-30"], grain)
                self.assertEqual([",".join(row).encode() for row in lines], list(oracle))
        self.cfg["history"].update(days=365, users_per_organization=1000)
        self.assertEqual(live, history.live(self.cfg, self.root))
        raw = live["batches"][0]["raw"]
        Path(raw["path"]).unlink()
        self.assertEqual(live, history.live(self.cfg, self.root))
        self.lines(raw)


if __name__ == "__main__":
    unittest.main()
