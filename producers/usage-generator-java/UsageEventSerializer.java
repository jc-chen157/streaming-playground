package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageEventV1;
import java.io.IOException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

/** Each producer owns its Avro writer and uses the same registry frame as the replay CLI. */
final class UsageEventSerializer implements Serializer<UsageEventV1> {
    private final AvroWire<UsageEventV1> wire;

    UsageEventSerializer(int schemaId) {
        wire = new AvroWire<>(schemaId, UsageEventV1.class);
    }

    @Override
    public byte[] serialize(String topic, UsageEventV1 event) {
        try {
            return wire.encode(event);
        } catch (IOException error) {
            throw new SerializationException("Cannot serialize usage event for " + topic, error);
        }
    }
}
