package dev.streamingplayground.usage;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.streamingplayground.usage.avro.UsageEventV1;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.SchemaNormalization;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;

/** Evidence is written in submission order, even when callbacks across partitions reorder. */
final class Evidence implements AutoCloseable {
    private final ObjectMapper json = new ObjectMapper();
    private final Path dir;
    private final BufferedWriter events;
    private boolean first = true;
    private final BufferedWriter records;
    private final BufferedWriter probes;
    private final Map<Integer, Range> ranges = new LinkedHashMap<>();
    private final MessageDigest business = sha256();
    private final MessageDigest wire = sha256();

    Evidence(Path dir, int partitions) throws IOException {
        this.dir = Files.createDirectories(dir);
        this.events = Files.newBufferedWriter(dir.resolve("events.jsonl"), StandardOpenOption.CREATE_NEW);
        this.records = Files.newBufferedWriter(dir.resolve("records.jsonl"), StandardOpenOption.CREATE_NEW);
        probes = Files.newBufferedWriter(dir.resolve("probes.jsonl"), StandardOpenOption.CREATE_NEW);
        for (int p = 0; p < partitions; p++) {
            ranges.put(p, new Range());
        }
    }

    static Map<String, Object> fields(UsageEventV1 event) {
        var row = new LinkedHashMap<String, Object>();
        for (Schema.Field field : event.getSchema().getFields()) {
            Object value = event.get(field.pos());
            row.put(field.name(), value instanceof Instant time ? time.toEpochMilli() : value);
        }
        return row;
    }

    void submitted(UsageEventV1 event, int partition, boolean probe) throws IOException {
        var row = fields(event);
        events.write(json.writeValueAsString(row));
        events.newLine();
        if (first) {
            events.flush();
            first = false;
        }
        if (probe) {
            probes.write(json.writeValueAsString(Map.of("meter", event.getMeterId(),
                    "sent_ms", event.getPublishedAt().toEpochMilli())));
            probes.newLine();
            probes.flush();
        }
        row.remove("publishedAt");
        byte[] data = json.writeValueAsBytes(row);
        update(business, data);
        update(ranges.get(partition).business, data);
    }

    void acknowledged(ProducerRecord<byte[], byte[]> sent, RecordMetadata ack, long sourceOffset)
            throws IOException {
        acknowledged(sent, ack, sourceOffset, -1);
    }

    void acknowledged(ProducerRecord<byte[], byte[]> sent, RecordMetadata ack, long sourceOffset,
                      long latencyNanos) throws IOException {
        int partition = ack.partition();
        Range range = ranges.get(partition);
        if (range.count > 0 && ack.offset() != range.end) {
            throw new IOException("non-contiguous offsets in isolated partition " + partition);
        }
        if (range.count++ == 0) {
            range.start = ack.offset();
        }
        range.end = ack.offset() + 1;
        update(wire, sent.key());
        update(wire, sent.value());
        update(range.wire, sent.key());
        update(range.wire, sent.value());
        records.write(json.writeValueAsString(Map.of(
                "partition", partition, "offset", ack.offset(), "timestamp", ack.timestamp(),
                "ack_latency_ns", latencyNanos, "payload_bytes", sent.key().length + sent.value().length,
                "source_offset", sourceOffset < 0 ? ack.offset() : sourceOffset,
                "key", sent.key(), "value", sent.value(), "headers", List.of())));
        records.newLine();
    }

    void snapshot(Map<MetricName, ? extends Metric> metrics, long submitted) throws IOException {
        var counters = new LinkedHashMap<String, Object>();
        for (var entry : metrics.entrySet()) {
            var name = entry.getKey();
            if (entry.getValue().metricValue() instanceof Number value && Double.isFinite(value.doubleValue())) {
                counters.put(name.group() + "." + name.name() + name.tags(), value);
            }
        }
        var sample = Map.of("time_ms", System.currentTimeMillis(), "submitted", submitted, "metrics", counters);
        Files.writeString(dir.resolve("metrics.jsonl"), json.writeValueAsString(sample) + "\n",
                StandardOpenOption.APPEND, StandardOpenOption.CREATE);
    }

    void seal(String topic, int schemaId, long count, long elapsedNanos) throws IOException {
        events.flush();
        records.flush();
        var partitions = new LinkedHashMap<Integer, Object>();
        ranges.forEach((p, r) -> partitions.put(p, Map.of("start", r.start, "end", r.end,
                "count", r.count, "business_sha256", hex(r.business), "wire_sha256", hex(r.wire))));
        var schema = UsageEventV1.getClassSchema();
        Files.writeString(dir.resolve("writer.avsc"), schema.toString(), StandardOpenOption.CREATE_NEW);
        Files.writeString(dir.resolve("input-manifest.json"), json.writeValueAsString(Map.of(
                "topic", topic, "schema_id", schemaId, "count", count,
                "schema_fingerprint", Long.toHexString(SchemaNormalization.parsingFingerprint64(schema)),
                "business_sha256", hex(business), "wire_sha256", hex(wire),
                "elapsed_ns", elapsedNanos, "partitions", partitions)), StandardOpenOption.CREATE_NEW);
    }

    private static class Range {
        long start = -1;
        long end = -1;
        long count;
        final MessageDigest business = sha256();
        final MessageDigest wire = sha256();
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    private static void update(MessageDigest digest, byte[] data) {
        digest.update(ByteBuffer.allocate(4).putInt(data.length).array());
        digest.update(data);
    }

    private static String hex(MessageDigest digest) {
        return HexFormat.of().formatHex(digest.digest());
    }

    @Override
    public void close() throws IOException {
        try (events; records; probes) {
            // Close both writers even if one fails.
        }
    }
}
