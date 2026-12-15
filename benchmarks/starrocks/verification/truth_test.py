import unittest
from datetime import UTC, datetime
from unittest.mock import MagicMock

from benchmarks.starrocks.layouts.project import RAW_FIELDS, SOURCES
from benchmarks.starrocks.verification import truth


def event(event_id, time, units, cached, records):
    row = {f["name"]: f["default"] for f in RAW_FIELDS if "default" in f}
    millis = int(datetime.fromisoformat(time).replace(tzinfo=UTC).timestamp() * 1000)
    return dict(row, companyId=1, organizationId=2, userId=3, meterId="api_requests",
                eventId=event_id, occurredAt=millis, publishedAt=millis + 1,
                userCreatedAt=1500000000123, signupRegion="ca-central", signupChannel="partner",
                usageUnits=units, apiCached=cached, apiItemsRead=records)


EVENTS = [
    dict(event("a", "2026-01-01T09:03", 3, True, 2), roundTripMs=180, queueDepth=4),
    dict(event("b", "2026-01-01T09:08", 5, False, 4), roundTripMs=25, queueDepth=23),
    event("c", "2026-01-01T10:00", 1, True, 2**33),
]
PARAMS = dict(company_id=1, organization_id=2, user_id=3, meter_id="api_requests",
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

    def test_identical_user_and_hour_keep_quantities_separate(self):
        storage = dict(EVENTS[0], meterId="storage_byte_seconds", usageUnits=61440,
                       storageStandardByteSeconds=61440, storageObjectSeconds=60)
        transfer = dict(EVENTS[0], meterId="egress_bytes", usageUnits=800,
                        transferPublicBytes=800, transferOriginBytes=800)
        for event, expected in [(storage, (61440, 60, 61440, 0, 0, 0)), (transfer, (800, 800, 0, 0, 800, 0))]:
            params = dict(PARAMS, meter_id=event["meterId"])
            rows = truth.expected_query([*EVENTS, storage, transfer], "user_hourly_24h", "narrow", params)
            self.assertEqual([expected], [row[1:] for row in rows])

    def test_verify_raw_all_fields_and_identity(self):
        rows = [tuple(event[name] for name in truth.RAW_NAMES) for event in EVENTS]
        result = truth.verify(server(rows), "trial", "raw", reversed(EVENTS))
        self.assertEqual(result["actual_sha256"], result["expected_sha256"])
        corrupted = [dict(EVENTS[0], queueDepth=19)] + EVENTS[1:]
        with self.assertRaises(truth.Mismatch):
            truth.verify(server(rows), "trial", "raw", corrupted)

    def test_verify_all_measures_and_mismatch_evidence(self):
        measures = dict.fromkeys(SOURCES, 0)
        measures.update(event_count=2, usage_units=8, api_cached_events=1, api_items_read=6)
        row = (1, 2, 3, "api_requests", datetime(2026, 1, 1, 9), 1500000000123, "ca-central", "partner",
               *measures.values(), 5, 180, 23)
        result = truth.verify(server([row]), "trial", "usage_user_hourly", EVENTS[:2])
        self.assertEqual(result["actual_sha256"], result["expected_sha256"])
        for bad in ([], [row, row], [row[:-1] + (1,)], [(9,) + row[1:]]):
            with self.assertRaises(truth.Mismatch) as failure:
                truth.verify(server(bad), "trial", "usage_user_hourly", EVENTS[:2])
            self.assertFalse(failure.exception.result["ok"])

    def test_repeated_event_is_additive(self):
        rows = truth.expected_query([EVENTS[0]] * 2, "user_hourly_24h", "full", PARAMS)
        self.assertEqual(rows[0][1:3], (2, 6))
        self.assertEqual(len(rows[0]), 109)
        self.assertEqual(rows[0][-6:], (3, 180, 4, 1500000000123, "ca-central", "partner"))

    def test_maxima_across_user_time_grains(self):
        for query in ("user_10m_1h", "user_hourly_24h", "user_daily_30d", "user_lifetime"):
            params = PARAMS.copy()
            if query == "user_10m_1h":
                params["start_ms"] += 9 * 3600000
                params["end_ms"] = params["start_ms"] + 3600000
            if query == "user_daily_30d":
                params["end_ms"] = params["start_ms"] + 30 * 86400000
            rows = truth.expected_query(reversed(EVENTS), query, "full", params)
            self.assertEqual(rows[0][-6:], (5, 180, 23, 1500000000123, "ca-central", "partner"))

    def test_conflicting_user_profile_across_hours_and_meters_fails_verification(self):
        for change in (dict(userCreatedAt=1), dict(signupRegion="us-east"), dict(signupChannel="paid")):
            other = dict(EVENTS[2], meterId="other", **change)
            with self.assertRaisesRegex(truth.Mismatch, "conflicting_user_profile"):
                truth.verify(server([]), "trial", "usage_user_hourly", [EVENTS[0], other])


if __name__ == "__main__":
    unittest.main()
