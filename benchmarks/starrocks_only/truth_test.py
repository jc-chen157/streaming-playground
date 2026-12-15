from datetime import datetime
import gzip
import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, patch

from benchmarks.starrocks_only import truth, layouts


DAY = "2026-01-30"
PREV = "2026-01-29"


def vector(count, units, peak, latency, queue):
    return [count, units, *([0] * 100), peak, latency, queue]


def line(period, measures, meter="api_requests", region="ca"):
    return ",".join(map(str, [1, 1, 1, meter, period, 123, region, "paid", *measures])).encode()


def millis(day, hour):
    return int(datetime.fromisoformat(f"{day}T{hour}:00:00Z").timestamp() * 1000)


class TruthTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.cfg = {
            "strategy": "query_time",
            "reads": {"projection": "narrow", "days": 1},
            "history": {"end_utc": "2026-01-31T00:00:00Z"},
        }
        self.p = dict(
            company_id=1,
            organization_id=1,
            user_id=1,
            meter_id="api_requests",
            start_ms=millis(DAY, "00"),
            end_ms=millis("2026-01-31", "00"),
        )

    def file(self, name, lines, day=DAY):
        path = self.folder / (name + ".csv.gz")
        data = b"".join(row + b"\n" for row in lines)
        path.write_bytes(gzip.compress(data))
        return dict(day=day, path=str(path), plain_sha256=hashlib.sha256(data).hexdigest())

    def test_independent_fold_and_merge_utc_boundary_peak_and_late_update(self):
        raw = [
            line(millis(DAY, "00"), vector(1, 10, 10, 17, 3)),
            line(millis(PREV, "23"), vector(1, 22, 22, 2, 4)),
            line(millis(DAY, "23"), vector(1, 5, 5, 80, 7)),
            line(millis(DAY, "23") + 10, vector(1, 2, 2, 3, 1)),
            line(millis(DAY, "23") + 20, vector(1, 1, 1, 0, 0), meter="probe_0"),
        ]
        live = {"event_count": len(raw), "batches": [{"raw": self.file("observations", raw)}]}
        updates = truth._fold(live)
        self.assertEqual({DAY, PREV}, set(updates["daily"]))
        seed = line(DAY + " 00:00:00", vector(46, 99, 8, 5, 10))
        files = [self.file("daily", [seed])]
        rows = list(truth._merge(files, updates["daily"][DAY], "daily"))
        self.assertEqual(line(DAY + " 00:00:00", vector(49, 116, 10, 80, 10)), rows[0])
        self.assertEqual(line(DAY + " 00:00:00", vector(1, 1, 1, 0, 0), meter="probe_0"), rows[1])
        params = [self.p, dict(self.p, user_id=2), self.p]
        results = truth.expected(self.cfg, {"daily": files}, live, params)
        self.assertEqual(((datetime(2026, 1, 30), 116, 0, 0, 0, 0, 0),), results[0])
        self.assertEqual((), results[1])
        self.assertIs(results[0], results[2])

    def test_integrity_and_profile_checks(self):
        record = line(millis(DAY, "23"), vector(1, 2, 2, 1, 1))
        raw = self.file("raw", [record])
        with self.assertRaisesRegex(truth.Mismatch, "checksum"):
            list(truth._lines(raw | {"plain_sha256": "bad"}))
        with self.assertRaisesRegex(truth.Mismatch, "observations"):
            truth._fold({"event_count": 2, "batches": [{"raw": raw}]})
        seed = line(DAY + " 00:00:00", vector(46, 99, 8, 5, 10), region="other")
        updates = truth._fold({"event_count": 1, "batches": [{"raw": raw}]})
        with self.assertRaisesRegex(truth.Mismatch, "Signup"):
            list(truth._merge([self.file("seed", [seed])], updates["daily"][DAY], "daily"))

    def test_streaming_oracle_and_unchanged_partition_reuse(self):
        hourly = line(DAY + "," + DAY + " 00:00:00", vector(2, 12, 10, 7, 3))
        daily = line(DAY + " 00:00:00", vector(2, 12, 10, 7, 3))
        history = dict(
            hourly=[self.file("hourly", [hourly])],
            daily=[self.file("daily", [daily])],
            hourly_rows=1,
            daily_rows=1,
            event_count=2,
        )
        conn = MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.__iter__.side_effect = [iter([(hourly.decode(),)]), iter([(daily.decode(),)]), iter([])]
        with (
            patch.object(layouts, "count", return_value=2),
            patch.object(
                layouts, "partition_versions", return_value={DAY: {"hourly": [1, 123]}}
            ) as versions,
        ):
            seed = truth.verify(conn, "trial", self.cfg, history)
            self.assertEqual([DAY], seed["rescanned"])
            self.assertEqual(history["daily"][0]["plain_sha256"], seed["days"][DAY]["daily"]["sha256"])
            same = truth.verify(conn, "trial", self.cfg, history, seed=seed)
            self.assertEqual([], same["rescanned"])
            versions.return_value = {DAY: {"hourly": [1, 124]}}
            with self.assertRaisesRegex(truth.Mismatch, "hourly"):
                truth.verify(conn, "trial", self.cfg, history, seed=seed)

    def test_retention_date_math(self):
        start = millis("2025-01-31", "00")
        long_cfg = self.cfg | {"reads": {"days": 365, "projection": "full"}}
        row = line("2025-01-31 00:00:00", vector(2, 12, 10, 7, 3))
        history = {"daily": [self.file("older", [row], day="2025-01-31")]}
        with self.assertRaises(ValueError):
            truth.expected(self.cfg, history, None, [self.p | {"start_ms": start}])
        result = truth.expected(long_cfg, history, None, [self.p | {"start_ms": start}])
        self.assertEqual(datetime(2025, 1, 31), result[0][0][0])
        self.assertEqual((10, 7, 3, 123, "ca", "paid"), result[0][0][-6:])


if __name__ == "__main__":
    unittest.main()
