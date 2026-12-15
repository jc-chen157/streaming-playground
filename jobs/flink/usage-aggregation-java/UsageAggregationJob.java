package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageEventV1;
import dev.streamingplayground.usage.avro.UsageUserDailyDeltaV1;
import dev.streamingplayground.usage.avro.UsageUserHourlyDeltaV1;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.ByteArraySchema;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class UsageAggregationJob {
    static final long DEFAULT_FLUSH_MS = 10_000;

    record Options(String run, String broker, String registry, String topic, String hourly, String daily,
                   long flush, long checkpoint, Integer parallelism) {
        static Options parse(String... args) {
            if (args.length % 2 != 0) {
                throw new IllegalArgumentException("Each job argument requires a value");
            }
            Map<String, String> options = new HashMap<>();
            for (int i = 0; i < args.length; i += 2) {
                if (options.put(args[i], args[i + 1]) != null) {
                    throw new IllegalArgumentException("Duplicate job argument " + args[i]);
                }
            }
            return new Options(options.get("--run-id"), options.get("--bootstrap"), options.get("--registry"),
                    options.get("--topic"), options.get("--output-topic"), options.get("--daily-output-topic"),
                    Long.parseLong(options.getOrDefault("--flush-ms", Long.toString(DEFAULT_FLUSH_MS))),
                    Long.parseLong(options.getOrDefault("--checkpoint-ms", "5000")),
                    options.containsKey("--parallelism") ? Integer.valueOf(options.get("--parallelism")) : null);
        }

        Options {
            if (run == null || !run.matches("[a-zA-Z0-9_-]{1,100}") || flush <= 0
                    || checkpoint < 100 || checkpoint > 300_000 || (parallelism != null && parallelism < 1)) {
                throw new IllegalArgumentException("Invalid run ID, flush/checkpoint interval or parallelism");
            }
            if (broker == null || broker.isBlank() || registry == null || registry.isBlank()) {
                throw new IllegalArgumentException("Provide Kafka bootstrap and schema registry endpoints");
            }
            if (!validTopic(topic) || !validTopic(hourly) || topic.equals(hourly)
                    || (daily != null && (!validTopic(daily) || daily.equals(topic) || daily.equals(hourly)))) {
                throw new IllegalArgumentException("Provide distinct valid Kafka input and output topics");
            }
        }

        private static boolean validTopic(String name) {
            return name != null && name.matches("[A-Za-z0-9._-]{1,249}") && !name.equals(".") && !name.equals("..");
        }

        String jobName() {
            return "usage-aggregation-" + run;
        }
    }

    public static void main(String[] args) throws Exception {
        Options options = Options.parse(args);
        int inputId = AvroWire.register(options.registry(), options.topic(), UsageEventV1.getClassSchema());
        int hourlyId = AvroWire.register(options.registry(), options.hourly(), UsageUserHourlyDeltaV1.getClassSchema());
        int dailyId = options.daily() == null ? 0 :
                AvroWire.register(options.registry(), options.daily(), UsageUserDailyDeltaV1.getClassSchema());
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        configure(env, options, inputId, hourlyId, dailyId);
        env.execute(options.jobName());
    }

    static void configure(StreamExecutionEnvironment env, Options options, int inputId, int hourlyId, int dailyId) {
        var config = new Configuration();
        config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, "file:///opt/flink/checkpoints/" + options.run());
        env.configure(config);
        if (options.parallelism() != null) {
            env.setParallelism(options.parallelism());
        }
        env.enableCheckpointing(options.checkpoint(), CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().setCheckpointTimeout(60_000);
        env.getCheckpointConfig().setExternalizedCheckpointRetention(
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        var source = KafkaSource.<UsageEventV1>builder()
                .setBootstrapServers(options.broker())
                .setTopics(options.topic())
                .setGroupId(options.jobName())
                .setProperty("isolation.level", "read_committed")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new UsageEventDeserializer(inputId))
                .build();
        var events = env.fromSource(source, WatermarkStrategy.noWatermarks(), "usage-events").uid("usage-events-v1");

        // Preserve the original hourly UIDs, state descriptors and transactional prefix for savepoints.
        events.keyBy(UserHourKey::fromEvent)
                .process(new DeltaEmitter.Hourly(options.flush(), hourlyId))
                .name("usage-hourly-deltas").uid("usage-hourly-deltas-v5")
                .sinkTo(sink(options.broker(), options.hourly(), options.jobName()))
                .name("usage-hourly-output").uid("usage-committed-output-v1");
        if (options.daily() != null) {
            events.keyBy(UserDayKey::fromEvent)
                    .process(new DeltaEmitter.Daily(options.flush(), dailyId))
                    .name("usage-daily-deltas").uid("usage-daily-deltas-v1")
                    .sinkTo(sink(options.broker(), options.daily(), options.jobName() + "-daily"))
                    .name("usage-daily-output").uid("usage-daily-committed-output-v1");
        }
    }

    private static KafkaSink<byte[]> sink(String broker, String topic, String prefix) {
        return KafkaSink.<byte[]>builder()
                .setBootstrapServers(broker)
                .setRecordSerializer(KafkaRecordSerializationSchema.<byte[]>builder()
                        .setTopic(topic).setValueSerializationSchema(new ByteArraySchema()).build())
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setProperty("transaction.timeout.ms", "900000")
                .setTransactionalIdPrefix(prefix)
                .build();
    }
}
