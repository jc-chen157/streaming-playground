package dev.streamingplayground.usage;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.streamingplayground.usage.avro.UsageEventV1;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;

public final class UsageGenerator {
    private record Pending(ProducerRecord<byte[], byte[]> record, Future<RecordMetadata> ack, long sourceOffset) {
        void finish(Evidence evidence) throws Exception {
            evidence.acknowledged(record, ack.get(35, TimeUnit.SECONDS), sourceOffset);
        }
    }

    public static void main(String[] args) throws Exception {
        var options = new HashMap<String, String>();
        for (int i = 0; i < args.length; i += 2) {
            options.put(args[i], args[i + 1]);
        }
        var json = new ObjectMapper();
        JsonNode input = json.readTree(Path.of(options.get("--input")).toFile());
        var scenario = Scenario.read(input);
        String topic = options.get("--topic");
        int id = AvroWire.register(options.get("--registry"), topic, UsageEventV1.getClassSchema());
        var codec = new AvroWire<>(id, UsageEventV1.class);
        var config = Map.<String, Object>of(
                "bootstrap.servers", options.get("--bootstrap"),
                "enable.idempotence", true, "acks", "all",
                "request.timeout.ms", 10_000, "delivery.timeout.ms", 30_000, "max.block.ms", 15_000);
        try (var producer = new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer());
             var restore = options.containsKey("--restore") ? Files.newBufferedReader(Path.of(options.get("--restore"))) : null;
             var evidence = new Evidence(Path.of(options.get("--output")), scenario.partitions())) {
            if (producer.partitionsFor(topic).size() != scenario.partitions()) {
                throw new IOException("partition count mismatch for " + topic);
            }
            long start = System.nanoTime();
            var queue = new ArrayDeque<Pending>();
            for (long i = 0; i < scenario.count(); i++) {
                long index = input.path("start_index").asLong(0) + i;
                UsageEventV1 event;
                ProducerRecord<byte[], byte[]> record;
                long sourceOffset = -1;
                if (restore == null) {
                    event = scenario.eventAt(index);
                    if (scenario.rate() > 0) {
                        long target = start + (long) (i * 1_000_000_000.0 / scenario.rate());
                        TimeUnit.NANOSECONDS.sleep(target - System.nanoTime());
                    }
                    if (scenario.mode().equals("live")) {
                        event.setPublishedAt(Instant.ofEpochMilli(System.currentTimeMillis()));
                    }
                    byte[] bytes = scenario.fixture().equals("invalid") ? new byte[] {1} : codec.encode(event);
                    record = new ProducerRecord<>(topic, scenario.partition(event),
                            scenario.key(event).getBytes(java.nio.charset.StandardCharsets.UTF_8), bytes);
                } else {
                    var line = restore.readLine();
                    if (line == null) {
                        throw new IOException("short replay archive");
                    }
                    var archived = json.readTree(line);
                    byte[] bytes = archived.required("value").binaryValue();
                    event = codec.decode(bytes);
                    int partition = archived.required("partition").intValue();
                    if (partition != scenario.partition(event) || !archived.required("headers").isEmpty()) {
                        throw new IOException("unexpected replay partition or headers");
                    }
                    sourceOffset = archived.required("offset").longValue();
                    record = new ProducerRecord<>(topic, partition, archived.required("timestamp").longValue(),
                            archived.required("key").binaryValue(), bytes);
                }
                var ack = producer.send(record);
                queue.addLast(new Pending(record, ack, sourceOffset));
                evidence.submitted(event, record.partition(), scenario.probe(index));
                if (queue.size() >= 256) {
                    queue.removeFirst().finish(evidence);
                }
            }
            if (restore != null && restore.readLine() != null) {
                throw new IOException("unexpected additional archived records");
            }
            producer.flush();
            for (var pending : queue) {
                pending.finish(evidence);
            }
            evidence.seal(topic, id, scenario.count(), System.nanoTime() - start);
        }
    }
}
