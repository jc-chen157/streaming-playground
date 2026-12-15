package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageEventV1;
import java.io.IOException;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.formats.avro.typeutils.AvroTypeInfo;

/** Verify the Kafka frame at the source and keep the raw event typed through keyBy. */
final class UsageEventDeserializer implements DeserializationSchema<UsageEventV1> {
    private final int schemaId;
    private transient AvroWire<UsageEventV1> wire;

    UsageEventDeserializer(int schemaId) {
        this.schemaId = schemaId;
    }

    @Override
    public UsageEventV1 deserialize(byte[] bytes) throws IOException {
        if (wire == null) {
            wire = new AvroWire<>(schemaId, UsageEventV1.class);
        }
        return wire.decode(bytes);
    }

    @Override
    public TypeInformation<UsageEventV1> getProducedType() {
        return new AvroTypeInfo<>(UsageEventV1.class);
    }

    @Override
    public boolean isEndOfStream(UsageEventV1 event) {
        return false;
    }
}
