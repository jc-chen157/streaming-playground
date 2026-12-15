import unittest

from benchmarks.starrocks_only import planning, sweep


class SweepTest(unittest.TestCase):
    def test_all_arms_share_control_levels_before_refinement(self):
        for ceiling in (0, 1, 4, 6, 12, 20, 24, 25, 28, 40, 55, 67):
            rows = []
            while (rate := sweep.next_rate(rows)) is not None:
                self.assertNotIn(rate, [r["offered"] for r in rows])
                rows.append(dict(offered=rate, kept_up=rate <= ceiling))
            self.assertEqual([r["offered"] for r in rows[:7]], [2, 3, 5, 8, 13, 21, 25])
            self.assertEqual(max([r["offered"] for r in rows if r["kept_up"]], default=0), ceiling)
            self.assertEqual(min(r["offered"] for r in rows if not r["kept_up"]), ceiling + 1)
        self.assertIsNone(sweep.next_rate([dict(offered=x, kept_up=True) for x in sweep.RATES]))

    def test_confirmation_ends_at_repeatable_rate(self):
        rows = [dict(offered=q, kept_up=q < 13) for q in (2, 3, 5, 8, 13, 21, 25)]
        self.assertEqual(8, sweep.confirm_rate(rows))
        rows.append(dict(offered=8, kept_up=False))
        self.assertEqual(5, sweep.confirm_rate(rows))
        rows.append(dict(offered=5, kept_up=True))
        self.assertIsNone(sweep.confirm_rate(rows))

    def test_confirmation_schedule(self):
        d = planning.read(planning.DEFAULT, 1)
        sweep.configure(d, ["explicit_daily"], [9, 10, 11, 12])
        self.assertEqual([9, 10, 11, 12, 12, 11, 10, 9], d["sweep"]["rates"])
        for invalid in ([], [1, 1], [0], [234], list(range(1, 10))):
            with self.assertRaises(ValueError):
                sweep.configure(planning.read(planning.DEFAULT, 1), None, invalid)

    def test_config_uses_separate_live_horizon(self):
        d = planning.read(planning.DEFAULT, 1)
        duration = sweep.configure(d, None)
        self.assertEqual(list(d["configs"]), list(sweep.STRATEGIES))
        t = sweep.input_config(d)["timing"]
        self.assertEqual(duration * sweep.LIMIT, t["warmup_s"] + t["ingest_s"] + t["mixed_s"])
        self.assertLessEqual(duration * sweep.LIMIT, 3600)
        self.assertEqual(d["config"]["timing"]["mixed_s"], 90)
        self.assertEqual(len(list(planning.trace(d["config"]))), 180)
        self.assertEqual(d["sizing"]["live_events"], duration * sweep.LIMIT * 1000)

    def test_step_preserves_unique_ids_and_absolute_raw_truth(self):
        live = dict(
            batches=[
                dict(
                    sequence=i,
                    release_s=10 * (i + 1),
                    event_count=40,
                    raw={"path": str(i)},
                    probes=[dict(meter_id=f"probe_{10 * i}", scheduled_s=i * 10)],
                )
                for i in range(4)
            ]
        )
        first = sweep.window(live, 0, 20)
        last = sweep.window(live, 20, 20)
        self.assertEqual(last["event_count"], 80)
        self.assertEqual([10, 20], [b["release_s"] for b in last["batches"]])
        self.assertEqual([0, 10], [b["probes"][0]["scheduled_s"] for b in last["batches"]])
        self.assertEqual(last["batches"][0]["probes"][0]["meter_id"], "probe_20")
        self.assertEqual(live["batches"][2]["probes"][0]["scheduled_s"], 20)
        self.assertEqual([0, 1, 2, 3], [b["sequence"] for b in first["batches"] + last["batches"]])
        self.assertEqual(last["batches"][0]["raw"], live["batches"][2]["raw"])
        with self.assertRaises(ValueError):
            sweep.window(live, 20, 21)


if __name__ == "__main__":
    unittest.main()
