package dev.streamingplayground.usage;

import static org.junit.jupiter.api.Assertions.*;

import dev.streamingplayground.usage.avro.UsageEventV1;
import dev.streamingplayground.usage.avro.UsageUserDailyDeltaV1;
import dev.streamingplayground.usage.avro.UsageUserHourlyDeltaV1;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;

class AggregationTest {
    private final AvroWire<UsageEventV1> events = new AvroWire<>(5, UsageEventV1.class);
    private final AvroWire<UsageUserHourlyDeltaV1> deltas = new AvroWire<>(6, UsageUserHourlyDeltaV1.class);

    private UsageEventV1 event(String when, long units) {
        return UsageEventV1.newBuilder().setCompanyId(1).setOrganizationId(2).setUserId(3)
                .setUserCreatedAt(Instant.ofEpochMilli(1234)).setSignupRegion("ca-central").setSignupChannel("partner")
                .setOccurredAt(Instant.parse(when)).setPublishedAt(Instant.EPOCH)
                .setMeterId("api_requests").setEventId("test-" + units).setUsageUnits(units)
                .setApiItemsRead(2).setApiCached(true).setApiResponseBytes(3_000_000_000L).build();
    }

    private static final class Cell<T> implements ValueState<T> {
        private T value;
        @Override public T value() { return value; }
        @Override public void update(T value) { this.value = value; }
        @Override public void clear() { value = null; }
    }

    @Test
    void oneKafkaSourceAndExactlyTheRequestedBranches() throws Exception {
        var args = new ArrayList<>(List.of("--run-id", "graph", "--bootstrap", "kafka:29092",
                "--registry", "http://registry:8080", "--topic", "raw", "--output-topic", "hourly",
                "--parallelism", "2"));
        for (boolean daily : List.of(false, true)) {
            if (daily) {
                args.addAll(List.of("--daily-output-topic", "daily"));
            }
            var options = UsageAggregationJob.Options.parse(args.toArray(String[]::new));
            try (var env = StreamExecutionEnvironment.getExecutionEnvironment()) {
                UsageAggregationJob.configure(env, options, 5, 6, daily ? 7 : 0);
                assertEquals(2, env.getParallelism());
                var graph = env.getStreamGraph();
                assertEquals(1, graph.getSourceIDs().size());
                var names = graph.getStreamNodes().stream().map(n -> n.getOperatorName()).toList();
                assertTrue(names.contains("usage-hourly-deltas"), names.toString());
                assertTrue(names.stream().anyMatch(n -> n.contains("usage-hourly-output")), names.toString());
                assertEquals(daily, names.contains("usage-daily-deltas"), names.toString());
                assertEquals(daily, names.stream().anyMatch(n -> n.contains("usage-daily-output")), names.toString());
            }
        }
    }

    @Test
    void validatesOutputTopicsAndParallelismBeforeRegistration() {
        for (var daily : List.of("", " ", "hourly", "raw", "../invalid")) {
            assertThrows(IllegalArgumentException.class, () -> UsageAggregationJob.Options.parse(
                    "--run-id", "graph", "--bootstrap", "kafka:29092", "--registry", "http://registry:8080",
                    "--topic", "raw", "--output-topic", "hourly", "--daily-output-topic", daily));
        }
        assertThrows(IllegalArgumentException.class, () -> UsageAggregationJob.Options.parse(
                "--run-id", "graph", "--bootstrap", "kafka:29092", "--registry", "http://registry:8080",
                "--topic", "raw", "--output-topic", "hourly", "--parallelism", "0"));
    }

    @Test
    void dailyStateShufflesAndRestoresAcrossHoursButRejectsOtherDaysAndProfiles() throws Exception {
        var early = event("2026-01-01T00:00:00Z", 10);
        var late = event("2026-01-01T23:59:59.999Z", 5);
        var tomorrow = event("2026-01-02T00:00:00Z", 7);
        var key = UserDayKey.fromEvent(early);
        assertEquals(key, checkpoint(UserDayKey.class, key));
        assertEquals(key, UserDayKey.fromEvent(late));
        assertNotEquals(key, UserDayKey.fromEvent(tomorrow));
        assertNotEquals(UserHourKey.fromEvent(early), UserHourKey.fromEvent(late));
        var first = UserDailyUsage.process(null, late);
        var restored = checkpoint(UserDailyUsage.class, first);
        var next = UserDailyUsage.process(restored, early);
        assertEquals(5, first.columns().usageUnits());
        assertEquals(15, next.columns().usageUnits());
        assertEquals(10, next.columns().maxUsageUnits());
        assertThrows(IllegalArgumentException.class, () -> UserDailyUsage.process(next, tomorrow));
        early.setSignupChannel("different");
        assertThrows(IllegalArgumentException.class, () -> UserDailyUsage.process(next, early));
    }

    @Test
    void dailyWindowsMergeRawEventsOnceAndEmitLateEventsAsNewIncrements() throws Exception {
        var wire = new AvroWire<>(7, UsageUserDailyDeltaV1.class);
        var windows = DeltaEmitter.Windows.daily(10_000, new Cell<>(), new Cell<>(), 7);
        var timers = new ArrayList<Long>();
        var frames = new ArrayList<byte[]>();
        var out = new ListCollector<>(frames);
        windows.add(event("2026-01-01T09:01:00Z", 10), 400, timers::add, out);
        windows.add(event("2026-01-01T09:05:00Z", 2), 650, timers::add, out);
        windows.add(event("2026-01-01T16:01:00Z", 5), 9_999, timers::add, out);
        assertTrue(frames.isEmpty());
        windows.onTimer(10_000, out);
        windows.add(event("2026-01-01T09:00:00Z", 3), 10_400, timers::add, out);
        windows.onTimer(20_000, out);
        assertEquals(List.of(10_000L, 20_000L), timers);
        assertEquals(2, frames.size());
        var first = wire.decode(frames.getFirst());
        var second = wire.decode(frames.getLast());
        assertEquals(Instant.parse("2026-01-01T00:00:00Z"), first.getBucketStart());
        assertEquals(first.getBucketStart(), second.getBucketStart());
        assertEquals(4, first.getEventCount() + second.getEventCount());
        assertEquals(17, first.getUsageUnits());
        assertEquals(3, second.getUsageUnits());
        assertEquals(10, Math.max(first.getMaxUsageUnits(), second.getMaxUsageUnits()));
        assertThrows(java.io.IOException.class, () -> deltas.decode(frames.getFirst()));
    }

    @Test
    void flushesOneDeltaPerActiveTenSecondWindowAndSkipsIdleWindows() throws Exception {
        var windows = DeltaEmitter.Windows.hourly(UsageAggregationJob.DEFAULT_FLUSH_MS, new Cell<>(), new Cell<>(), 6);
        var timers = new ArrayList<Long>();
        var frames = new ArrayList<byte[]>();
        var out = new ListCollector<>(frames);
        var raw = event("2026-01-01T09:57:00Z", 3);
        windows.add(raw, 12_345, timers::add, out);
        windows.add(raw, 19_999, timers::add, out);
        assertEquals(List.of(20_000L), timers);
        assertTrue(frames.isEmpty());
        windows.onTimer(20_000, out);
        assertEquals(1, frames.size());
        var delta = deltas.decode(frames.getFirst());
        assertEquals(2, delta.getEventCount());
        assertEquals(6, delta.getUsageUnits());
        assertEquals(Instant.parse("2026-01-01T09:00:00Z"), delta.getBucketStart());
        assertNull(windows.pending().value());
        assertNull(windows.end().value());

        windows.add(raw, 41_200, timers::add, out);
        assertEquals(List.of(20_000L, 50_000L), timers);
        windows.onTimer(50_000, out);
        assertEquals(2, frames.size());
        assertEquals(3, deltas.decode(frames.getLast()).getUsageUnits());
    }

    @Test
    void eventExactlyAtBoundaryStartsANewWindowEvenIfOldTimerIsDelayed() throws Exception {
        var windows = DeltaEmitter.Windows.hourly(10_000, new Cell<>(), new Cell<>(), 6);
        var timers = new ArrayList<Long>();
        var frames = new ArrayList<byte[]>();
        var out = new ListCollector<>(frames);
        windows.add(event("2026-01-01T09:57:00Z", 3), 9_999, timers::add, out);
        windows.add(event("2026-01-01T09:03:00Z", 5), 10_000, timers::add, out);
        assertEquals(List.of(10_000L, 20_000L), timers);
        windows.onTimer(10_000, out);
        assertEquals(1, frames.size());
        assertEquals(3, deltas.decode(frames.getFirst()).getUsageUnits());
        windows.onTimer(20_000, out);
        assertEquals(2, frames.size());
        assertEquals(5, deltas.decode(frames.getLast()).getUsageUnits());
    }

    @Test
    void restoresPendingIncrementFromBeforeWindowDeadlinesWereTracked() throws Exception {
        var pending = new Cell<UserHourlyUsage>();
        var raw = event("2026-01-01T09:57:00Z", 3);
        pending.update(UserHourlyUsage.process(null, raw));
        var windows = DeltaEmitter.Windows.hourly(2_000, pending, new Cell<>(), 6);
        var frames = new ArrayList<byte[]>();
        var out = new ListCollector<>(frames);
        windows.add(raw, 3100, time -> assertEquals(4000, time), out);
        windows.onTimer(3500, out);
        assertEquals(1, frames.size());
        windows.onTimer(4000, out);
        assertEquals(2, frames.size());
        for (var frame : frames) {
            assertEquals(1, deltas.decode(frame).getEventCount());
        }
    }

    @Test
    void processReturnsANewRecordWithoutChangingPreviousStateOrRetainingTheEvent() throws Exception {
        var raw = event("2026-01-01T23:03:00Z", 3);
        var first = UserHourlyUsage.process(null, raw);
        var second = event("2026-01-01T23:59:59.999Z", 5);
        second.setApiItemsRead(4);
        second.setApiCached(false);
        var next = UserHourlyUsage.process(first, second);
        assertTrue(UserHourlyUsage.class.isRecord());
        assertNotSame(first, next);
        assertEquals(first.key(), next.key());
        assertEquals(1L, first.eventCount());
        assertEquals(3L, first.usageUnits());
        assertEquals(2L, first.apiItemsRead());
        assertEquals(next, UserHourlyUsage.process(first, second));

        // Flink may reuse the mutable Avro input once processElement returns.
        second.setUsageUnits(42);
        second.setMeterId("other");
        var result = deltas.decode(deltas.encode(UsageProjection.toDelta(next)));
        assertEquals("api_requests", result.getMeterId().toString());
        assertEquals(Instant.parse("2026-01-01T23:00:00Z"), result.getBucketStart());
        assertEquals(2L, result.getEventCount());
        assertEquals(8L, result.getUsageUnits());
        assertEquals(1L, result.getApiCachedEvents());
        assertEquals(6L, result.getApiItemsRead());
        assertEquals(6_000_000_000L, result.getApiResponseBytes());
    }

    @Test
    void peaksUseIndependentMaximaAndSignupAttributesAreFixed() throws Exception {
        var firstEvent = event("2026-01-01T09:27:00Z", 9);
        firstEvent.setRoundTripMs(14);
        firstEvent.setQueueDepth(22);
        var first = UserHourlyUsage.process(null, firstEvent);
        var late = event("2026-01-01T09:01:00Z", 5);
        late.setRoundTripMs(87);
        late.setQueueDepth(4);
        var next = UserHourlyUsage.process(first, late);
        assertEquals(14, next.usageUnits());
        assertEquals(9, next.maxUsageUnits());
        assertEquals(87, next.maxRoundTripMs());
        assertEquals(22, next.maxQueueDepth());
        assertEquals(14, first.maxRoundTripMs());
        assertEquals(next, UserHourlyUsage.process(UserHourlyUsage.process(null, late), firstEvent));
        var delta = deltas.decode(deltas.encode(UsageProjection.toDelta(next)));
        assertEquals(9, delta.getMaxUsageUnits());
        assertEquals(87, delta.getMaxRoundTripMs());
        assertEquals(22, delta.getMaxQueueDepth());
        assertEquals(first.userCreatedAt(), delta.getUserCreatedAt());
        assertEquals(first.signupRegion(), delta.getSignupRegion().toString());
        assertEquals(first.signupChannel(), delta.getSignupChannel().toString());

        late.setSignupRegion("eu-west");
        assertThrows(IllegalArgumentException.class, () -> UserHourlyUsage.process(first, late));
        late.setSignupRegion(first.signupRegion());
        late.setSignupChannel("paid");
        assertThrows(IllegalArgumentException.class, () -> UserHourlyUsage.process(first, late));
        late.setSignupChannel(first.signupChannel());
        late.setUserCreatedAt(Instant.EPOCH);
        assertThrows(IllegalArgumentException.class, () -> UserHourlyUsage.process(first, late));
    }

    @Test
    void nullAfterFlushStartsALateDeltaForTheOriginalHour() {
        var emitted = UserHourlyUsage.process(null, event("2026-01-01T09:03:00Z", 10));
        var late = UserHourlyUsage.process(null, event("2026-01-01T09:01:00Z", 2));
        assertEquals(emitted.key(), late.key());
        assertEquals(2, late.usageUnits());
        assertEquals(10, Math.max(emitted.maxUsageUnits(), late.maxUsageUnits()));
        assertEquals(emitted.userCreatedAt(), late.userCreatedAt());
        assertEquals(1, late.eventCount());
    }

    @Test
    void keyIncludesEveryTenantLevelMeterAndUtcHour() {
        var raw = event("1970-01-01T00:01:00Z", 1);
        var key = UserHourKey.fromEvent(raw);
        assertEquals(new UserHourKey(1, 2, 3, "api_requests", Instant.EPOCH), key);
        raw.setCompanyId(2);
        assertNotEquals(key, UserHourKey.fromEvent(raw));
        raw.setCompanyId(1);
        raw.setOrganizationId(3);
        assertNotEquals(key, UserHourKey.fromEvent(raw));
        raw.setOrganizationId(2);
        raw.setUserId(4);
        assertNotEquals(key, UserHourKey.fromEvent(raw));
        raw.setUserId(3);
        raw.setMeterId("egress_bytes");
        assertNotEquals(key, UserHourKey.fromEvent(raw));

        var previous = UserHourlyUsage.process(null, event("2026-01-01T23:59:59.999Z", 1));
        var midnight = event("2026-01-02T00:00:00Z", 2);
        assertNotEquals(previous.key(), UserHourKey.fromEvent(midnight));
        assertThrows(IllegalArgumentException.class, () -> UserHourlyUsage.process(previous, midnight));
    }

    @Test
    void rawAvroSurvivesKafkaDecodingAndTheFlinkShuffle() throws Exception {
        var input = new UsageEventDeserializer(5);
        var raw = event("2026-02-03T04:05:06Z", 7);
        var decoded = input.deserialize(events.encode(raw));
        var serializer = input.getProducedType().createSerializer(new SerializerConfigImpl());
        var bytes = new DataOutputSerializer(1024);
        serializer.serialize(decoded, bytes);
        var shuffled = serializer.deserialize(new DataInputDeserializer(bytes.getCopyOfBuffer()));
        assertEquals(raw, shuffled);
        assertEquals(UserHourKey.fromEvent(raw), UserHourKey.fromEvent(shuffled));
        assertThrows(java.io.IOException.class, () -> input.deserialize(new byte[]{1}));
    }

    private static <T> T checkpoint(Class<T> type, T value) throws Exception {
        var info = TypeInformation.of(type);
        assertInstanceOf(PojoTypeInfo.class, info);
        var serializer = info.createSerializer(new SerializerConfigImpl());
        var bytes = new DataOutputSerializer(1024);
        serializer.serialize(value, bytes);
        return serializer.deserialize(new DataInputDeserializer(bytes.getCopyOfBuffer()));
    }

    @Test
    @SuppressWarnings("unchecked")
    void allColumnsMatchTheStarRocksMappingThroughShuffleAndMerge() throws Exception {
        Map<String, Object> schema;
        try (var input = getClass().getResourceAsStream("/usage-schemas.yaml")) {
            schema = new Yaml().load(input);
        }
        var measures = (Map<String, Map<String, String>>) schema.get("measures");
        var flags = measures.get("flag_counts");
        var counters = measures.get("counters");
        var raw = event("2026-02-03T04:05:06Z", 7);
        raw.setRoundTripMs(33);
        raw.setQueueDepth(12);
        long value = 3_000_000_000L;
        for (String source : counters.values()) {
            raw.put(source, ++value);
        }
        // One true flag at a time exposes even a swap between two equally frequent flags.
        for (String active : flags.values()) {
            flags.values().forEach(source -> raw.put(source, source.equals(active)));
            var row = UserHourlyUsage.process(null, raw);
            assertEquals(row.key(), checkpoint(UserHourKey.class, row.key()));
            var restored = checkpoint(UserHourlyUsage.class, row);
            assertEquals(row, restored);
            var next = UserHourlyUsage.process(restored, raw);
            var delta = deltas.decode(deltas.encode(UsageProjection.toDelta(next)));
            var daily = UserDailyUsage.process(UserDailyUsage.process(null, raw), raw);
            var dailyDelta = UsageProjection.toDelta(daily);
            assertEquals(Instant.parse("2026-02-03T00:00:00Z"), dailyDelta.getBucketStart());
            assertEquals(113, UserHourlyUsage.class.getRecordComponents().length);
            for (var field : UserHourlyUsage.class.getRecordComponents()) {
                String column = field.getName().replaceAll("[A-Z]", "_$0").toLowerCase(Locale.ROOT);
                assertEquals(field.getAccessor().invoke(next), delta.get(column), column);
                assertEquals(field.getAccessor().invoke(daily.columns()), dailyDelta.get(column), column);
                if (!column.equals("bucket_start")) {
                    assertEquals(delta.get(column), dailyDelta.get(column), column);
                }
            }
            assertEquals(raw.getCompanyId(), delta.getCompanyId());
            assertEquals(raw.getOrganizationId(), delta.getOrganizationId());
            assertEquals(raw.getUserId(), delta.getUserId());
            assertEquals("api_requests", delta.getMeterId().toString());
            assertEquals(Instant.parse("2026-02-03T04:00:00Z"), delta.getBucketStart());
            assertEquals(2L, delta.getEventCount());
            assertEquals(14L, delta.getUsageUnits());
            flags.forEach((column, source) ->
                    assertEquals(source.equals(active) ? 2L : 0L, delta.get(column), column));
            counters.forEach((column, source) ->
                    assertEquals(2L * (long) raw.get(source), delta.get(column), column));
        }
    }

    @Test
    void rejectsMalformedInputsAndOverflowWithoutChangingPreviousState() {
        var raw = event("2026-01-01T11:15:00Z", 3);
        raw.setApiItemsRead(-1);
        assertThrows(IllegalArgumentException.class, () -> UserHourlyUsage.process(null, raw));
        raw.setUserId(0);
        raw.setApiItemsRead(1);
        assertThrows(IllegalArgumentException.class, () -> UserHourlyUsage.process(null, raw));

        var first = event("2026-01-01T11:15:00Z", 1);
        first.setTransferSegments(Long.MAX_VALUE);
        var previous = UserHourlyUsage.process(null, first);
        var next = event("2026-01-01T11:20:00Z", 2);
        next.setTransferSegments(1);
        assertThrows(ArithmeticException.class, () -> UserHourlyUsage.process(previous, next));
        assertEquals(1, previous.eventCount());
        assertEquals(1, previous.usageUnits());
        assertEquals(Long.MAX_VALUE, previous.transferSegments());
    }
}
