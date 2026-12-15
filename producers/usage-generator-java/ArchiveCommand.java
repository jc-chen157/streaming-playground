package dev.streamingplayground.usage;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.streamingplayground.usage.avro.UsageEventV1;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** Byte-exact CLI for evidence, frozen replays and intentionally corrupt fixtures. */
public final class ArchiveCommand {
    private record Receipt(RecordMetadata metadata, long latencyNanos) {}

    private record Pending(ProducerRecord<byte[], byte[]> record, CompletableFuture<Receipt> ack, long sourceOffset) {
        void finish(Evidence evidence) throws Exception {
            Receipt receipt = ack.get(35, TimeUnit.SECONDS);
            evidence.acknowledged(record, receipt.metadata(), sourceOffset, receipt.latencyNanos());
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
            var generator = new UsageGenerator(topic, scenario, input.path("start_index").asLong(0));
            long start = System.nanoTime();
            var queue = new ArrayDeque<Pending>();
            long nextSample = start;
            long sampleInterval = TimeUnit.SECONDS.toNanos(input.path("sample_s").asLong(5));
            for (long i = 0; i < scenario.count(); i++) {
                UsageEventV1 event;
                ProducerRecord<byte[], byte[]> record;
                long sourceOffset = -1;
                if (restore == null) {
                    var generated = generator.next(i);
                    event = generated.value();
                    byte[] bytes = scenario.fixture().equals("invalid") ? new byte[] {1} : codec.encode(event);
                    record = new ProducerRecord<>(topic, generated.partition(),
                            generated.key().getBytes(java.nio.charset.StandardCharsets.UTF_8), bytes);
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
                var ack = new CompletableFuture<Receipt>();
                long sent = System.nanoTime();
                producer.send(record, (metadata, error) -> {
                    if (error == null) {
                        ack.complete(new Receipt(metadata, System.nanoTime() - sent));
                    } else {
                        ack.completeExceptionally(error);
                    }
                });
                queue.addLast(new Pending(record, ack, sourceOffset));
                evidence.submitted(event, record.partition(), scenario.probe(generator.startIndex() + i));
                if (sent >= nextSample) {
                    evidence.snapshot(producer.metrics(), i + 1);
                    nextSample = sent + sampleInterval;
                }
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
            long elapsed = System.nanoTime() - start;
            evidence.snapshot(producer.metrics(), scenario.count());
            evidence.seal(topic, id, scenario.count(), elapsed);
        }
    }
}
