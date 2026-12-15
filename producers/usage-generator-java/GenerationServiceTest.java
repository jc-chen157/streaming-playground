package dev.streamingplayground.usage;

import static dev.streamingplayground.usage.GenerationService.Phase.*;
import static org.junit.jupiter.api.Assertions.*;

import dev.streamingplayground.usage.avro.UsageEventV1;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

class GenerationServiceTest {
    private static final String TOPIC = "usage.events.v1";
    private final MockProducer<String, UsageEventV1> broker = new MockProducer<>(
            false, null, new StringSerializer(), new UsageEventSerializer(123)) {
        @Override public List<PartitionInfo> partitionsFor(String topic) {
            return List.of(new PartitionInfo(topic, 0, null, null, null));
        }
        @Override public void close(Duration timeout) {
            // Like a shared Spring producer, keep outstanding callbacks until the test releases them.
        }
    };
    private final GenerationService service = new GenerationService(
            new GeneratorApplication.Destination("localhost:9092", "unused", TOPIC, 1),
            new KafkaTemplate<>(() -> broker));

    private GenerationRequest request(int count, int rate) {
        return new GenerationRequest(count, rate, "api_requests", 366,
                GenerationRequest.Distribution.UNIFORM, 2, 3, 20, 20);
    }

    private void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(5);
        assertTrue(condition.getAsBoolean(), service.status().toString());
    }

    @AfterEach
    void cleanup() {
        service.stop();
        broker.flush();
        service.close();
    }

    @Test
    void kafkaSerializerPreservesTheRegistryFrame() throws IOException {
        var event = request(1, 1).scenario(3, Instant.parse("2026-01-02T00:00:00Z")).eventAt(0);
        var encoded = new UsageEventSerializer(123).serialize(TOPIC, event);
        assertEquals(event, new AvroWire<>(123, UsageEventV1.class).decode(encoded));
        assertEquals(162, Evidence.fields(event).size());
    }

    @Test
    void tracksActualAcksAndKeepsOnlyRecentEvents() throws Exception {
        service.start(request(14, 1000));
        await(() -> broker.history().size() == 14);
        assertEquals(0, service.status().acknowledged());
        assertNull(service.latest());
        var record = broker.history().getFirst();
        assertEquals(TOPIC, record.topic());
        assertEquals("1|1|1|api_requests", record.key());
        assertEquals(0, record.partition());
        assertEquals("api_requests", record.value().getMeterId());
        broker.flush();
        await(() -> service.status().phase() == COMPLETED);
        var status = service.status();
        assertEquals(14, status.acknowledged());
        assertEquals(14, status.partitions().getFirst().count());
        assertEquals(12, status.recent().size());
        assertEquals(service.latest().getEventId(), status.recent().getFirst().id());
        assertEquals(14, status.rates().stream().mapToInt(Integer::intValue).sum());
    }

    @Test
    void stopWaitsForPendingSendsAndRejectsConcurrentStarts() throws Exception {
        service.start(request(100, 2));
        await(() -> !broker.history().isEmpty());
        assertThrows(IllegalStateException.class, () -> service.start(request(1, 1)));
        assertEquals(STOPPING, service.stop().phase());
        assertThrows(IllegalStateException.class, () -> service.start(request(1, 1)));
        broker.flush();
        await(() -> service.status().phase() == STOPPED);
        assertEquals(service.status().submitted(), service.status().acknowledged());
        assertTrue(service.status().submitted() < 100);
    }

    @Test
    void failedAckIsNotCountedAsPublishedAndNextRunResets() throws Exception {
        service.start(request(1, 1));
        await(() -> !broker.history().isEmpty());
        broker.errorNext(new IllegalStateException("offline"));
        await(() -> service.status().phase() == FAILED);
        assertEquals(0, service.status().acknowledged());
        assertEquals(1, service.status().failed());
        assertNotNull(service.status().error());
        var next = service.start(request(1, 1));
        assertNull(next.error());
        assertEquals(0, next.failed());
        await(() -> broker.history().size() == 2);
        broker.flush();
        await(() -> service.status().phase() == COMPLETED);
    }

    @Test
    void mixedModeSelectsOnlyTheThreeBillableMeters() {
        var request = new GenerationRequest(100, 20, "mixed", 42,
                GenerationRequest.Distribution.UNIFORM, 1, 1, 1, 20);
        assertEquals(List.of("api_requests", "storage_byte_seconds", "egress_bytes"),
                request.scenario(3, Instant.now()).meters());
    }

    @Test
    void interactiveRunsAllowUpToTenMillionEvents() {
        var settings = request(10_000_000, 1000);
        assertEquals(10_000_000, settings.scenario(3, Instant.EPOCH).count());
        assertThrows(IllegalArgumentException.class, () -> request(10_000_001, 1000));
    }

    @Test
    void badRequestsLeaveTheGeneratorIdle() {
        assertThrows(IllegalArgumentException.class, () -> request(0, 5));
        assertThrows(IllegalArgumentException.class, () -> request(1, 0));
        assertThrows(IllegalArgumentException.class, () -> request(1, 10001));
        assertEquals(IDLE, service.status().phase());
    }
}
