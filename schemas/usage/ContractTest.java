package dev.streamingplayground.usage;

import static org.junit.jupiter.api.Assertions.*;

import dev.streamingplayground.usage.avro.UsageEventV1;
import dev.streamingplayground.usage.avro.UsageUserDailyDeltaV1;
import dev.streamingplayground.usage.avro.UsageUserHourlyDeltaV1;
import java.io.ByteArrayOutputStream;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificDatumWriter;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;

class ContractTest {
    @Test
    void wideContractCompilesAndRoundTrips() throws Exception {
        assertEquals(21, Runtime.version().feature());
        var schema = UsageEventV1.getClassSchema();
        assertEquals(162, schema.getFields().size());
        var builder = UsageEventV1.newBuilder()
                .setEventId("00000000-0000-0000-0000-000000000001")
                .setOccurredAt(Instant.EPOCH).setPublishedAt(Instant.EPOCH.plusMillis(1))
                .setCompanyId(1).setOrganizationId(2).setUserId(3)
                .setUserCreatedAt(Instant.EPOCH).setSignupRegion("ca-central").setSignupChannel("organic")
                .setMeterId("api_requests").setUsageUnits(9);
        var event = builder.build();
        assertEquals(0, event.getApiResponseBytes());
        assertFalse(event.getApiCached());
        roundTrip(event);
        for (var field : schema.getFields().subList(12, 162)) {
            Object value = switch (field.schema().getType()) {
                case BOOLEAN -> true;
                case INT -> field.pos();
                case LONG -> 3_000_000_000L + field.pos();
                default -> throw new AssertionError(field);
            };
            event.put(field.pos(), value);
        }
        roundTrip(event);
        assertThrows(org.apache.avro.AvroMissingFieldException.class, () -> builder.clearMeterId().build());
    }

    private void roundTrip(UsageEventV1 event) throws Exception {
        var bytes = new ByteArrayOutputStream();
        var encoder = EncoderFactory.get().binaryEncoder(bytes, null);
        new SpecificDatumWriter<>(UsageEventV1.class).write(event, encoder);
        encoder.flush();
        var decoder = DecoderFactory.get().binaryDecoder(bytes.toByteArray(), null);
        assertEquals(event, new SpecificDatumReader<>(UsageEventV1.class).read(null, decoder));
    }

    @Test
    @SuppressWarnings("unchecked")
    void everyRetainedFeatureMapsExactlyOnce() throws Exception {
        try (var input = getClass().getResourceAsStream("/usage-schemas.yaml")) {
            Map<String, Object> root = new Yaml().load(input);
            var raw = (Map<String, Object>) root.get("raw_event");
            var features = (Map<String, Object>) raw.get("features");
            var retained = (Map<String, Map<String, List<String>>>) features.get("retained");
            var measures = (Map<String, Map<String, String>>) root.get("measures");
            var output = UsageUserHourlyDeltaV1.getClassSchema().getFields();
            assertEquals(113, output.size());
            assertEquals(output, UsageUserDailyDeltaV1.getClassSchema().getFields(),
                    "Daily and hourly deltas must have identical ordered columns and types");
            assertEquals(List.of("company_id", "organization_id", "user_id", "meter_id",
                    "bucket_start", "user_created_at", "signup_region", "signup_channel",
                    "event_count", "usage_units"),
                    output.subList(0, 10).stream().map(Schema.Field::name).toList());
            assertEquals(List.of("max_usage_units", "max_round_trip_ms", "max_queue_depth"),
                    output.subList(110, 113).stream().map(Schema.Field::name).toList());
            int index = 10;
            for (String group : List.of("flag_counts", "counters")) {
                String type = group.equals("flag_counts") ? "boolean" : "long";
                var expected = retained.values().stream().flatMap(g -> g.get(type).stream()).toList();
                var sources = measures.get(group);
                assertEquals(50, sources.size());
                assertEquals(50, new HashSet<>(sources.values()).size());
                assertEquals(new HashSet<>(expected), new HashSet<>(sources.values()));
                for (var entry : sources.entrySet()) {
                    assertEquals(type, UsageEventV1.getClassSchema().getField(entry.getValue()).schema().getType().getName());
                    assertEquals(entry.getKey(), output.get(index++).name());
                }
            }
        }
    }
}
