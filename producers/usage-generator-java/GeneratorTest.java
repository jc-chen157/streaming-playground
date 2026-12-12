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
            assertTrue(one.getBytesScanned() > Integer.MAX_VALUE);
            assertEquals(one, codec.decode(codec.encode(two)));
        }
        assertEquals("probe_9", scenario.eventAt(9).getMeterId());
        var wrong = new AvroWire<>(722, UsageEventV1.class);
        assertThrows(IOException.class, () -> codec.decode(wrong.encode(scenario.eventAt(0))));
        assertThrows(IOException.class, () -> codec.decode(new byte[0]));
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
        assertEquals(0L, generated.eventAt(3).getRecordsReceived());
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
