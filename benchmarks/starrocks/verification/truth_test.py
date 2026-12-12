import unittest
from datetime import UTC, datetime
from unittest.mock import MagicMock

from benchmarks.starrocks.layouts.project import RAW_FIELDS, SOURCES
from benchmarks.starrocks.verification import truth


def event(event_id, time, units, gpu, records):
    row = {f["name"]: f["default"] for f in RAW_FIELDS if "default" in f}
    millis = int(datetime.fromisoformat(time).replace(tzinfo=UTC).timestamp() * 1000)
    return dict(row, companyId=1, organizationId=2, userId=3, meterId="calls",
                eventId=event_id, occurredAt=millis, publishedAt=millis + 1,
                usageUnits=units, usedGpu=gpu, recordsReceived=records)


EVENTS = [
    event("a", "2026-01-01T09:03", 3, True, 2),
    event("b", "2026-01-01T09:08", 5, False, 4),
    event("c", "2026-01-01T10:00", 1, True, 2**33),
]
PARAMS = dict(company_id=1, organization_id=2, user_id=3, meter_id="calls",
              start_ms=1767225600000, end_ms=1767312000000)


def server(rows):
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value.__iter__.return_value = rows
    return conn


class TruthTest(unittest.TestCase):
    def test_explicit_golden(self):
        rows = [(datetime(2026, 1, 1, 9), 8, 1, 6, 0, 0, 0),
                (datetime(2026, 1, 1, 10), 1, 1, 2**33, 0, 0, 0)]
        ignored = [dict(EVENTS[0], companyId=9), dict(EVENTS[0], meterId="bytes"),
                   dict(EVENTS[0], occurredAt=PARAMS["end_ms"])]
        truth.verify_query(rows, EVENTS[::-1] + ignored, "user_hourly_24h", "narrow", PARAMS)
        with self.assertRaises(truth.Mismatch):
            truth.verify_query(rows[1:], EVENTS, "user_hourly_24h", "narrow", PARAMS)

    def test_verify_raw_all_fields_and_identity(self):
        rows = [tuple(event[name] for name in truth.RAW_NAMES) for event in EVENTS]
        result = truth.verify(server(rows), "trial", "raw", reversed(EVENTS))
        self.assertEqual(result["actual_sha256"], result["expected_sha256"])
        corrupted = [dict(EVENTS[0], queueDepth=19)] + EVENTS[1:]
        with self.assertRaises(truth.Mismatch):
            truth.verify(server(rows), "trial", "raw", corrupted)

    def test_verify_all_measures_and_mismatch_evidence(self):
        measures = dict.fromkeys(SOURCES, 0)
        measures.update(event_count=2, usage_units=8, used_gpu_events=1, records_received=6)
        row = (1, 2, 3, "calls", datetime(2026, 1, 1, 9), *measures.values())
        result = truth.verify(server([row]), "trial", "usage_user_hourly", EVENTS[:2])
        self.assertEqual(result["actual_sha256"], result["expected_sha256"])
        for bad in ([], [row, row], [row[:-1] + (1,)], [(9,) + row[1:]]):
            with self.assertRaises(truth.Mismatch) as failure:
                truth.verify(server(bad), "trial", "usage_user_hourly", EVENTS[:2])
            self.assertFalse(failure.exception.result["ok"])

    def test_repeated_event_is_additive(self):
        rows = truth.expected_query([EVENTS[0]] * 2, "user_hourly_24h", "full", PARAMS)
        self.assertEqual(rows[0][1:3], (2, 6))
        self.assertEqual(len(rows[0]), 103)


if __name__ == "__main__":
    unittest.main()
