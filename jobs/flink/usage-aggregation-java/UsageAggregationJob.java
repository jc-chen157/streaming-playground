package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageEventV1;
import dev.streamingplayground.usage.avro.UsageUserHourlyDeltaV1;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.ByteArraySchema;
import org.apache.flink.api.common.typeinfo.Types;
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
    public static void main(String[] args) throws Exception {
        Map<String, String> options = new HashMap<>();
        for (int i = 0; i < args.length; i += 2) {
            options.put(args[i], args[i + 1]);
        }
        String run = options.get("--run-id");
        long flush = Long.parseLong(options.getOrDefault("--flush-ms", "1000"));
        long checkpoint = Long.parseLong(options.getOrDefault("--checkpoint-ms", "5000"));
        if (!run.matches("[a-zA-Z0-9_-]{1,100}") || flush <= 0 || checkpoint < 100 || checkpoint > 300_000) {
            throw new IllegalArgumentException("invalid run ID or flush/checkpoint interval");
        }
        String broker = options.get("--bootstrap");
        String registry = options.get("--registry");
        String topic = options.get("--topic");
        String output = options.get("--output-topic");
        String job = "usage-aggregation-" + run;
        int inputId = AvroWire.register(registry, topic, UsageEventV1.getClassSchema());
        int outputId = AvroWire.register(registry, output, UsageUserHourlyDeltaV1.getClassSchema());
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var config = new Configuration();
        config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, "file:///opt/flink/checkpoints/" + run);
        env.configure(config);
        env.enableCheckpointing(checkpoint, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().setCheckpointTimeout(60_000);
        env.getCheckpointConfig().setExternalizedCheckpointRetention(
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        var source = KafkaSource.<byte[]>builder()
                .setBootstrapServers(broker)
                .setTopics(topic)
                .setGroupId(job)
                .setProperty("isolation.level", "read_committed")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new ByteArraySchema())
                .build();
        var sink = KafkaSink.<byte[]>builder()
                .setBootstrapServers(broker)
                .setRecordSerializer(KafkaRecordSerializationSchema.<byte[]>builder()
                        .setTopic(output).setValueSerializationSchema(new ByteArraySchema()).build())
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setProperty("transaction.timeout.ms", "900000")
                .setTransactionalIdPrefix(job)
                .build();

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "usage-events").uid("usage-events-v1")
                .map(new UsageProjection(inputId)).uid("usage-project-v1")
                .keyBy(row -> row.f0, Types.TUPLE(Types.LONG, Types.LONG, Types.LONG, Types.STRING, Types.LONG))
                .process(new DeltaEmitter(flush, outputId)).uid("usage-hourly-deltas-v1")
                .sinkTo(sink).uid("usage-committed-output-v1");
        env.execute(job);
    }
}
