package dev.streamingplayground.usage;

import dev.streamingplayground.usage.GeneratorApplication.Destination;
import dev.streamingplayground.usage.avro.UsageEventV1;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.stereotype.Service;

/** One local run at a time. Only acknowledgements advance the chart and event feed. */
@Service
public final class GenerationService implements AutoCloseable {
    public enum Phase { IDLE, RUNNING, STOPPING, STOPPED, COMPLETED, FAILED }
    public record Partition(int id, int count, Long offset) {}
    public record Sample(String id, long sentAt, long occurredAt, long company, long organization,
                         long user, String meter, long units, int partition, long offset) {}
    public record Status(String topic, String broker, Phase phase, GenerationRequest settings,
                         int submitted, int acknowledged, int failed, long elapsedMs,
                         List<Integer> rates, List<Partition> partitions, List<Sample> recent, String error) {}

    private final Destination destination;
    private final KafkaOperations<String, UsageEventV1> kafka;
    private final ExecutorService worker = Executors.newSingleThreadExecutor();
    private final ArrayDeque<Sample> recent = new ArrayDeque<>();
    private final ArrayList<Partition> partitions = new ArrayList<>();
    private final ArrayDeque<Integer> rates = new ArrayDeque<>();
    private Phase phase = Phase.IDLE;
    private GenerationRequest settings;
    private UsageEventV1 latest;
    private int submitted;
    private int acknowledged;
    private int failed;
    private long started;
    private long elapsed;
    private long second;
    private String error;

    public GenerationService(Destination destination, KafkaOperations<String, UsageEventV1> kafka) {
        this.destination = destination;
        this.kafka = kafka;
        resetStats();
    }

    private void resetStats() {
        submitted = acknowledged = failed = 0;
        elapsed = second = 0;
        error = null;
        latest = null;
        recent.clear();
        rates.clear();
        rates.add(0);
        partitions.clear();
        for (int p = 0; p < destination.partitions(); p++) {
            partitions.add(new Partition(p, 0, null));
        }
    }

    private boolean active() {
        return phase == Phase.RUNNING || phase == Phase.STOPPING;
    }

    public synchronized Status start(GenerationRequest request) {
        if (active()) {
            throw new IllegalStateException("A run is already active");
        }
        Scenario scenario = request.scenario(destination.partitions(), Instant.now());
        resetStats();
        settings = request;
        started = System.nanoTime();
        phase = Phase.RUNNING;
        worker.execute(() -> generate(scenario));
        return status();
    }

    public synchronized Status stop() {
        if (phase == Phase.RUNNING) {
            phase = Phase.STOPPING;
        }
        return status();
    }

    private void tick() {
        elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        while (second < elapsed / 1000) {
            if (rates.size() == 60) {
                rates.removeFirst();
            }
            rates.addLast(0);
            second++;
        }
    }

    public synchronized Status status() {
        if (active()) {
            tick();
        }
        return new Status(destination.topic(), destination.bootstrap(), phase, settings,
                submitted, acknowledged, failed, elapsed, List.copyOf(rates), List.copyOf(partitions),
                List.copyOf(recent), error);
    }

    synchronized UsageEventV1 latest() {
        return latest;
    }

    private synchronized void received(UsageEventV1 event, RecordMetadata ack, Throwable failure) {
        if (failure != null) {
            failed++;
            fail(failure);
            return;
        }
        tick();
        latest = event;
        acknowledged++;
        rates.addLast(rates.removeLast() + 1);
        Partition p = partitions.get(ack.partition());
        partitions.set(p.id(), new Partition(p.id(), p.count() + 1, ack.offset()));
        recent.addFirst(new Sample(event.getEventId().toString(), event.getPublishedAt().toEpochMilli(),
                event.getOccurredAt().toEpochMilli(), event.getCompanyId(), event.getOrganizationId(),
                event.getUserId(), event.getMeterId().toString(), event.getUsageUnits(), p.id(), ack.offset()));
        if (recent.size() > 12) {
            recent.removeLast();
        }
    }

    private synchronized void fail(Throwable cause) {
        if (error == null) {
            error = cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
        }
    }

    private synchronized boolean accepting() {
        return phase == Phase.RUNNING && error == null;
    }

    private void generate(Scenario scenario) {
        var pending = new ArrayDeque<CompletableFuture<Void>>();
        try {
            if (kafka.partitionsFor(destination.topic()).size() != destination.partitions()) {
                throw new IllegalStateException("Kafka partition count differs from the workspace");
            }
            var generator = new UsageGenerator(destination.topic(), scenario, 0);
            for (long i = 0; i < scenario.count() && accepting(); i++) {
                if (pending.size() == 256) {
                    pending.removeFirst().join();
                }
                var record = generator.next(i);
                synchronized (this) {
                    if (!accepting()) {
                        break;
                    }
                    submitted++;
                }
                try {
                    pending.add(kafka.send(record).handle((result, cause) -> {
                        received(record.value(), cause == null ? result.getRecordMetadata() : null, cause);
                        return null;
                    }));
                } catch (RuntimeException failure) {
                    received(record.value(), null, failure);
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            fail(interrupted);
        } catch (Exception failure) {
            fail(failure);
        } finally {
            // Stop scheduling first, then account for every accepted send before another run starts.
            pending.forEach(CompletableFuture::join);
            synchronized (this) {
                tick();
                phase = error != null ? Phase.FAILED :
                        submitted == scenario.count() ? Phase.COMPLETED : Phase.STOPPED;
            }
        }
    }

    @Override
    public void close() {
        stop();
        worker.close();
    }
}
