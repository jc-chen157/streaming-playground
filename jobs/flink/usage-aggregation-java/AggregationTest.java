package dev.streamingplayground.usage;

import static org.junit.jupiter.api.Assertions.*;

import dev.streamingplayground.usage.avro.UsageEventV1;
import dev.streamingplayground.usage.avro.UsageUserHourlyDeltaV1;
import java.time.Instant;
import org.apache.flink.api.java.tuple.Tuple5;
import org.junit.jupiter.api.Test;

class AggregationTest {
    private final AvroWire<UsageEventV1> events = new AvroWire<>(5, UsageEventV1.class);
    private final AvroWire<UsageUserHourlyDeltaV1> deltas = new AvroWire<>(6, UsageUserHourlyDeltaV1.class);

    private UsageEventV1 event(String when, long units) {
        return UsageEventV1.newBuilder().setCompanyId(1).setOrganizationId(2).setUserId(3)
                .setOccurredAt(Instant.parse(when)).setPublishedAt(Instant.EPOCH)
                .setMeterId("api_requests").setEventId("test-" + units).setUsageUnits(units)
                .setRecordsReceived(2).setUsedGpu(true).setBytesScanned(3_000_000_000L).build();
    }

    @Test
    void sumsIncrementsAndPreservesEventTimeAcrossMidnight() throws Exception {
        var projection = new UsageProjection(5);
        var first = projection.map(events.encode(event("2026-01-01T23:03:00Z", 3)));
        var secondEvent = event("2026-01-01T23:59:59.999Z", 5);
        secondEvent.setRecordsReceived(4);
        secondEvent.setUsedGpu(false);
        var second = projection.map(events.encode(secondEvent));
        assertEquals(first.f0, second.f0);
        assertNotEquals(first.f0, projection.map(events.encode(event("2026-01-02T00:00:00Z", 6))).f0);
        DeltaEmitter.merge(first.f1, second.f1);
        var record = UsageProjection.output(first.f0, first.f1);
        var result = deltas.decode(deltas.encode(record));
        assertEquals(107, result.getSchema().getFields().size());
        assertEquals(Instant.parse("2026-01-01T23:00:00Z"), result.get("bucket_start"));
        assertEquals(2L, result.get("event_count"));
        assertEquals(8L, result.get("usage_units"));
        assertEquals(1L, result.get("used_gpu_events"));
        assertEquals(6L, result.get("records_received"));
        assertEquals(6_000_000_000L, result.get("bytes_scanned"));
    }

    @Test
    void keyIncludesEveryTenantLevelAndMeter() throws Exception {
        var projection = new UsageProjection(5);
        var raw = event("1970-01-01T00:01:00Z", 1);
        var first = projection.map(events.encode(raw));
        assertEquals(Tuple5.of(1L, 2L, 3L, "api_requests", 0L), first.f0);
        raw.setCompanyId(2);
        assertNotEquals(first.f0, projection.map(events.encode(raw)).f0);
        raw.setCompanyId(1);
        raw.setMeterId("compute_ms");
        assertNotEquals(first.f0, projection.map(events.encode(raw)).f0);
    }

    @Test
    void rejectsMalformedInputsAndOverflow() throws Exception {
        var projection = new UsageProjection(5);
        var raw = event("2026-01-01T11:15:00Z", 3);
        raw.setRecordsReceived(-1);
        assertThrows(IllegalArgumentException.class, () -> projection.map(events.encode(raw)));
        raw.setUserId(0);
        raw.setRecordsReceived(1);
        assertThrows(IllegalArgumentException.class, () -> projection.map(events.encode(raw)));
        assertThrows(ArithmeticException.class, () -> DeltaEmitter.merge(new long[]{Long.MAX_VALUE}, new long[]{1}));
    }
}
