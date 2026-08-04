package dev.streamingplayground.ecommerce;

import dev.streamingplayground.ecommerce.avro.OrderAnalyticsV1;
import dev.streamingplayground.ecommerce.avro.OrderCreatedV1;
import dev.streamingplayground.ecommerce.avro.OrderRejectedV1;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.OutputTag;

public final class OrderAnalyticsJob {
    private static final Duration MAX_OUT_OF_ORDERNESS = Duration.ofSeconds(5);

    private OrderAnalyticsJob() {}

    public static void main(String[] args) throws Exception {
        JobConfig config = JobConfig.fromEnvironment();
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
        configureReliability(environment);

        KafkaSource<OrderCreatedV1> source = KafkaSource.<OrderCreatedV1>builder()
                .setBootstrapServers(config.kafkaBootstrapServers())
                .setTopics(config.ordersTopic())
                .setGroupId("flink-order-analytics-v1")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(ConfluentRegistryAvroDeserializationSchema.forSpecific(
                        OrderCreatedV1.class,
                        config.schemaRegistryUrl()))
                .build();

        WatermarkStrategy<OrderCreatedV1> watermarks = WatermarkStrategy
                .<OrderCreatedV1>forBoundedOutOfOrderness(MAX_OUT_OF_ORDERNESS)
                .withTimestampAssigner((order, ignored) -> order.getOccurredAt().toEpochMilli())
                .withIdleness(Duration.ofSeconds(5));

        OutputTag<OrderRejectedV1> rejectedTag = new OutputTag<>("rejected-orders") {};
        SingleOutputStreamOperator<OrderCreatedV1> validatedOrders = environment
                .fromSource(source, watermarks, "orders-v1")
                .uid("orders-v1-source")
                .process(new ValidateOrderFunction(rejectedTag, config.ordersTopic()))
                .name("validate-orders")
                .uid("validate-orders");

        SingleOutputStreamOperator<OrderCreatedV1> validOrders = validatedOrders
                .keyBy(OrderCreatedV1::getEventId)
                .process(new DeduplicateOrders())
                .name("deduplicate-orders")
                .uid("deduplicate-orders");

        DataStream<OrderAnalyticsV1> analytics = validOrders
                .flatMap(new CategoryContributionMapper())
                .name("category-contributions")
                .uid("category-contributions")
                .keyBy(value -> value.category() + ":" + value.currency())
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
                .aggregate(new CategoryAnalyticsAggregate(), new AddWindowMetadata())
                .name("category-minute-windows")
                .uid("category-minute-windows");

        analytics.sinkTo(KafkaSink.<OrderAnalyticsV1>builder()
                        .setBootstrapServers(config.kafkaBootstrapServers())
                        .setRecordSerializer(new KeyedAvroRecordSerializationSchema<>(
                                config.analyticsTopic(),
                                config.analyticsTopic() + "-value",
                                config.schemaRegistryUrl(),
                                OrderAnalyticsV1.class,
                                value -> value.getWindowStart() + ":" + value.getCategory()))
                        .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                        .setTransactionalIdPrefix("streaming-playground-order-analytics")
                        .build())
                .name("analytics-kafka-sink")
                .uid("analytics-kafka-sink");

        validatedOrders.getSideOutput(rejectedTag)
                .sinkTo(KafkaSink.<OrderRejectedV1>builder()
                        .setBootstrapServers(config.kafkaBootstrapServers())
                        .setRecordSerializer(new KeyedAvroRecordSerializationSchema<>(
                                config.dlqTopic(),
                                config.dlqTopic() + "-value",
                                config.schemaRegistryUrl(),
                                OrderRejectedV1.class,
                                OrderRejectedV1::getEventId))
                        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                        .build())
                .name("rejected-orders-kafka-sink")
                .uid("rejected-orders-kafka-sink");

        environment.execute("ecommerce-order-analytics");
    }

    private static void configureReliability(StreamExecutionEnvironment environment) {
        environment.enableCheckpointing(10_000, CheckpointingMode.EXACTLY_ONCE);
        environment.getCheckpointConfig().setMinPauseBetweenCheckpoints(5_000);
        environment.getCheckpointConfig().setCheckpointTimeout(60_000);
        environment.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        environment.getCheckpointConfig().setExternalizedCheckpointRetention(
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
    }
}
