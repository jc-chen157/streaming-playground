package dev.streamingplayground.usage;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.streamingplayground.usage.avro.UsageEventV1;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class GeneratorTest {
    private final ObjectMapper json = new ObjectMapper();

    @Test
    void stablePartitionsAndWideFrame() throws Exception {
        var scenario = Scenario.read(json.readTree("""
                {"count":100,"fixture":"wide","probe_every":10,"feature_density":1}
                """));
        var codec = new AvroWire<>(721, UsageEventV1.class);
        for (int i = 0; i < 100; i++) {
            var one = scenario.eventAt(i);
            var two = scenario.eventAt(i);
            assertEquals(one, two);
            assertEquals(scenario.partition(one), scenario.partition(two));
            assertTrue(one.getApiResponseBytes() > Integer.MAX_VALUE);
            assertEquals(one, codec.decode(codec.encode(two)));
        }
        assertEquals("probe_9", scenario.eventAt(9).getMeterId());
        var wrong = new AvroWire<>(722, UsageEventV1.class);
        assertThrows(IOException.class, () -> codec.decode(wrong.encode(scenario.eventAt(0))));
        assertThrows(IOException.class, () -> codec.decode(new byte[0]));
    }

    @Test
    void mixedRunsNeverCombineProductTypesAndUnitsReconcile() throws Exception {
        var meters = new java.util.HashSet<String>();
        for (double density : new double[]{0, 0.3, 1}) {
            var scenario = Scenario.read(json.readTree("""
                    {"count":250,"feature_density":%s,
                     "meters":["api_requests","storage_byte_seconds","egress_bytes"]}
                    """.formatted(density)));
            for (int i = 0; i < scenario.count(); i++) {
                var event = scenario.eventAt(i);
                String meter = event.getMeterId().toString();
                meters.add(meter);
                long units = event.getUsageUnits();
                assertTrue(units > 0);
                assertEquals(event, scenario.eventAt(i));
                for (var field : event.getSchema().getFields().subList(12, 162)) {
                    String group = field.name().startsWith("storage") ? "storage_byte_seconds"
                            : field.name().startsWith("transfer") ? "egress_bytes" : "api_requests";
                    if (!meter.equals(group)) {
                        assertEquals(field.defaultVal(), event.get(field.pos()), field.name());
                    }
                }
                switch (meter) {
                    case "api_requests" -> {
                        assertEquals(units, event.getApiReadRequests() + event.getApiWriteRequests()
                                + event.getApiListRequests() + event.getApiDeleteRequests());
                        assertEquals(units, event.getApiIncludedRequests() + event.getApiOverageRequests());
                        assertEquals(units, event.getApiBatchSize());
                    }
                    case "storage_byte_seconds" -> {
                        assertEquals(0, event.getOccurredAt().toEpochMilli() % 60000);
                        assertEquals(units, (long) event.getStorageObjectBytes() * event.getStorageSampleSeconds());
                        assertEquals(units, event.getStorageStandardByteSeconds()
                                + event.getStorageInfrequentByteSeconds() + event.getStorageArchiveByteSeconds());
                        assertEquals(units, event.getStorageIncludedByteSeconds() + event.getStorageOverageByteSeconds());
                    }
                    case "egress_bytes" -> {
                        assertEquals(units, event.getTransferPublicBytes() + event.getTransferPrivateBytes());
                        assertEquals(units, event.getTransferOriginBytes() + event.getTransferCachedBytes());
                        assertEquals(units, event.getTransferIncludedBytes() + event.getTransferOverageBytes());
                        assertEquals(units, event.getTransferDownloadBytes()
                                + event.getTransferStreamingBytes() + event.getTransferExportBytes());
                    }
                    default -> fail(meter);
                }
            }
        }
        assertEquals(java.util.Set.copyOf(UsageMeter.IDS), meters);
        assertThrows(IllegalArgumentException.class, () -> Scenario.read(json.readTree("""
                {"count":1,"meters":["mystery_units"]}
                """)));
    }

    @Test
    void signupProfileDependsOnlyOnTheScopedUser() throws Exception {
        var first = Scenario.read(json.readTree("""
                {"count":1,"feature_density":0}
                """)).eventAt(0);
        var other = Scenario.read(json.readTree("""
                {"count":10,"seed":88,"history_days":365,"companies":1,"organizations_per_company":1,
                 "users_per_organization":1,"meters":["egress_bytes"],"feature_density":1}
                """)).eventAt(9);
        assertNotEquals(first.getMeterId(), other.getMeterId());
        assertNotEquals(first.getOccurredAt(), other.getOccurredAt());
        assertTrue(first.getUserCreatedAt().isBefore(first.getOccurredAt()));
        assertNotEquals("unknown", first.getSignupRegion().toString());
        assertNotEquals("unknown", first.getSignupChannel().toString());
        assertEquals(first.getUserCreatedAt(), other.getUserCreatedAt());
        assertEquals(first.getSignupRegion(), other.getSignupRegion());
        assertEquals(first.getSignupChannel(), other.getSignupChannel());

        var fixture = Scenario.read(json.readTree("{\"count\":10,\"fixture\":\"direct\"}"));
        assertNotEquals(first.getUserCreatedAt(), fixture.eventAt(6).getUserCreatedAt());
        assertNotEquals(first.getUserCreatedAt(), fixture.eventAt(7).getUserCreatedAt());
        assertNotEquals(first.getUserCreatedAt(), fixture.eventAt(8).getUserCreatedAt());
    }

    @Test
    void repeatAndLateFixturesAreExplicit() throws Exception {
        var duplicate = Scenario.read(json.readTree("""
                {"count":2,"fixture":"duplicate"}
                """));
        assertEquals(duplicate.eventAt(0), duplicate.eventAt(1));
        var generated = Scenario.read(json.readTree("""
                {"count":10,"late_every":4,"feature_density":0}
                """));
        assertNotEquals(generated.eventAt(0).getEventId(), generated.eventAt(1).getEventId());
        assertEquals(generated.epoch(), generated.eventAt(3).getOccurredAt());
        assertFalse(generated.eventAt(3).getApiCached());
        assertThrows(IllegalArgumentException.class,
                () -> Scenario.read(json.readTree("{\"count\":1,\"feature_density\":1.1}")));
    }

    @Test
    void lateIncrementKeepsItsOriginalUserHour() throws Exception {
        var scenario = Scenario.read(json.readTree("""
                {"count":2,"fixture":"flink"}
                """));
        var first = scenario.eventAt(0);
        var late = scenario.eventAt(1);
        assertEquals(10, first.getUsageUnits());
        assertEquals(2, late.getUsageUnits());
        assertEquals(scenario.key(first), scenario.key(late));
        assertTrue(late.getOccurredAt().isBefore(first.getOccurredAt()));
        assertEquals(Instant.parse("2026-01-01T09:01:00Z"), late.getOccurredAt());
    }

    @Test
    void businessDigestExcludesOnlyPublicationTime(@TempDir Path dir) throws Exception {
        var scenario = Scenario.read(json.readTree("{\"count\":1}"));
        var event = scenario.eventAt(0);
        var codec = new AvroWire<>(7, UsageEventV1.class);
        for (int i = 0; i < 3; i++) {
            event.setPublishedAt(Instant.ofEpochMilli(i));
            if (i == 2) {
                event.setUsageUnits(0);
            }
            try (var evidence = new Evidence(dir.resolve("run" + i), 3)) {
                evidence.submitted(event, 0, true);
                var record = new ProducerRecord<>("usage", 0, new byte[] {1}, codec.encode(event));
                var ack = new RecordMetadata(new TopicPartition("usage", 0), 12, 0, 100, 1, 3);
                evidence.acknowledged(record, ack, -1);
                assertThrows(IOException.class, () -> evidence.acknowledged(record, ack, -1));
                evidence.seal("usage", 7, 1, 1);
            }
        }
        var one = json.readTree(Files.readString(dir.resolve("run0/input-manifest.json")));
        var two = json.readTree(Files.readString(dir.resolve("run1/input-manifest.json")));
        var three = json.readTree(Files.readString(dir.resolve("run2/input-manifest.json")));
        assertEquals(one.get("business_sha256"), two.get("business_sha256"));
        assertNotEquals(one.get("business_sha256"), three.get("business_sha256"));
        assertNotEquals(one.get("wire_sha256"), two.get("wire_sha256"));
        assertEquals(13, one.at("/partitions/0/end").asInt());
    }
}
