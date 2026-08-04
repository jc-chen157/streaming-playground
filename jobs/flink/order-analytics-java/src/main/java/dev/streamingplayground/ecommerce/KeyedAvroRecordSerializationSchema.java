package dev.streamingplayground.ecommerce;

import java.nio.charset.StandardCharsets;
import org.apache.avro.specific.SpecificRecord;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

final class KeyedAvroRecordSerializationSchema<T extends SpecificRecord>
        implements KafkaRecordSerializationSchema<T> {
    private final String topic;
    private final SerializationSchema<T> valueSerializer;
    private final SerializableFunction<T, String> keyExtractor;

    KeyedAvroRecordSerializationSchema(
            String topic,
            String subject,
            String registryUrl,
            Class<T> recordClass,
            SerializableFunction<T, String> keyExtractor) {
        this.topic = topic;
        this.valueSerializer = ConfluentRegistryAvroSerializationSchema.forSpecific(recordClass, subject, registryUrl);
        this.keyExtractor = keyExtractor;
    }

    @Override
    public void open(SerializationSchema.InitializationContext context, KafkaSinkContext sinkContext) throws Exception {
        valueSerializer.open(context);
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(T element, KafkaSinkContext context, Long timestamp) {
        String key = keyExtractor.apply(element);
        return new ProducerRecord<>(
                topic,
                null,
                timestamp,
                key == null ? null : key.getBytes(StandardCharsets.UTF_8),
                valueSerializer.serialize(element));
    }
}

