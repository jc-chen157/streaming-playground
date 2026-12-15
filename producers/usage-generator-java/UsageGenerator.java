package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageEventV1;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;

/** The server and archive command share the same event clock, key and partition. */
record UsageGenerator(String topic, Scenario scenario, long startIndex, long startedNanos) {
    UsageGenerator(String topic, Scenario scenario, long startIndex) {
        this(topic, scenario, startIndex, System.nanoTime());
    }

    ProducerRecord<String, UsageEventV1> next(long sequence) throws InterruptedException {
        var event = scenario.eventAt(startIndex + sequence);
        if (scenario.rate() > 0) {
            long target = startedNanos + (long) (sequence * 1_000_000_000.0 / scenario.rate());
            TimeUnit.NANOSECONDS.sleep(target - System.nanoTime());
        }
        if (scenario.mode().equals("live")) {
            event.setPublishedAt(Instant.ofEpochMilli(System.currentTimeMillis()));
        }
        return new ProducerRecord<>(topic, scenario.partition(event), scenario.key(event), event);
    }
}
