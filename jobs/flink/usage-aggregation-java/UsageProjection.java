package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageEventV1;
import dev.streamingplayground.usage.avro.UsageUserHourlyDeltaV1;
import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple5;
import org.yaml.snakeyaml.Yaml;

/** Keep Avro outside the network shuffle and checkpoint serializers. */
final class UsageProjection extends RichMapFunction<byte[],
        Tuple2<Tuple5<Long, Long, Long, String, Long>, long[]>> {
    private static final int KEYS = 5;
    private static final int MEASURES = 102;
    private final int inputId;
    private final int[] positions;
    private transient AvroWire<UsageEventV1> wire;

    UsageProjection(int inputId) throws IOException {
        this.inputId = inputId;
        this.positions = positions();
    }

    @SuppressWarnings("unchecked")
    private static int[] positions() throws IOException {
        try (var input = UsageProjection.class.getResourceAsStream("/usage-schemas.yaml")) {
            Map<String, Object> root = new Yaml().load(input);
            var mappings = (Map<String, Map<String, String>>) root.get("measures");
            var indices = new int[MEASURES];
            var fields = UsageUserHourlyDeltaV1.getClassSchema().getFields();
            for (int i = 2; i < indices.length; i++) {
                String name = fields.get(KEYS + i).name();
                String source = mappings.get("flag_counts").getOrDefault(name, mappings.get("counters").get(name));
                if (source == null || UsageEventV1.getClassSchema().getField(source) == null) {
                    throw new IllegalArgumentException("missing usage mapping for " + name);
                }
                indices[i] = UsageEventV1.getClassSchema().getField(source).pos();
            }
            return indices;
        }
    }

    @Override
    public Tuple2<Tuple5<Long, Long, Long, String, Long>, long[]> map(byte[] bytes) throws IOException {
        if (wire == null) {
            wire = new AvroWire<>(inputId, UsageEventV1.class);
        }
        UsageEventV1 event = wire.decode(bytes);
        if (event.getSchemaVersion() != 1 || event.getCompanyId() <= 0 || event.getOrganizationId() <= 0 ||
                event.getUserId() <= 0 || event.getUsageUnits() < 0 ||
                !event.getMeterId().toString().matches("[A-Za-z0-9_.-]{1,64}")) {
            throw new IllegalArgumentException("invalid usage event " + event.getEventId());
        }
        var key = Tuple5.of(event.getCompanyId(), event.getOrganizationId(), event.getUserId(),
                event.getMeterId().toString(), event.getOccurredAt().truncatedTo(ChronoUnit.HOURS).toEpochMilli());
        long[] delta = new long[MEASURES];
        delta[0] = 1;
        delta[1] = event.getUsageUnits();
        for (int i = 2; i < delta.length; i++) {
            Object value = event.get(positions[i]);
            delta[i] = value instanceof Boolean flag ? (flag ? 1L : 0L) : (Long) value;
            if (delta[i] < 0) {
                throw new IllegalArgumentException("negative counter in " + event.getEventId());
            }
        }
        return Tuple2.of(key, delta);
    }

    static UsageUserHourlyDeltaV1 output(Tuple5<Long, Long, Long, String, Long> key, long[] values) {
        var delta = new UsageUserHourlyDeltaV1();
        delta.put(0, key.f0);
        delta.put(1, key.f1);
        delta.put(2, key.f2);
        delta.put(3, key.f3);
        delta.put(4, Instant.ofEpochMilli(key.f4));
        for (int i = 0; i < MEASURES; i++) {
            delta.put(KEYS + i, values[i]);
        }
        return delta;
    }
}
