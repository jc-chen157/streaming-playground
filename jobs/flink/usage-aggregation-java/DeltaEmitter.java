package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageEventV1;
import dev.streamingplayground.usage.avro.UsageUserDailyDeltaV1;
import dev.streamingplayground.usage.avro.UsageUserHourlyDeltaV1;
import java.io.IOException;
import java.util.function.BiFunction;
import java.util.function.LongConsumer;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** Event time selects the UTC bucket. Processing time controls when its delta is emitted. */
abstract class DeltaEmitter<K, T> extends KeyedProcessFunction<K, UsageEventV1, byte[]> {
    private final long flushMillis;
    private final int outputId;
    private transient Windows<T> windows;

    DeltaEmitter(long flushMillis, int outputId) {
        this.flushMillis = flushMillis;
        this.outputId = outputId;
    }

    static final class Hourly extends DeltaEmitter<UserHourKey, UserHourlyUsage> {
        Hourly(long flushMillis, int outputId) {
            super(flushMillis, outputId);
        }

        @Override
        Windows<UserHourlyUsage> create(long interval, int id, ValueState<Long> end) {
            var pending = getRuntimeContext().getState(new ValueStateDescriptor<>("increments-v5", UserHourlyUsage.class));
            return Windows.hourly(interval, pending, end, id);
        }
    }

    static final class Daily extends DeltaEmitter<UserDayKey, UserDailyUsage> {
        Daily(long flushMillis, int outputId) {
            super(flushMillis, outputId);
        }

        @Override
        Windows<UserDailyUsage> create(long interval, int id, ValueState<Long> end) {
            var pending = getRuntimeContext().getState(new ValueStateDescriptor<>("daily-increments-v1", UserDailyUsage.class));
            return Windows.daily(interval, pending, end, id);
        }
    }

    abstract Windows<T> create(long interval, int id, ValueState<Long> end);

    @Override
    public void open(OpenContext context) {
        var end = getRuntimeContext().getState(new ValueStateDescriptor<>("window-end-ms", Long.class));
        windows = create(flushMillis, outputId, end);
    }

    @Override
    public void processElement(UsageEventV1 event, Context context, Collector<byte[]> out) throws IOException {
        var timers = context.timerService();
        windows.add(event, timers.currentProcessingTime(), timers::registerProcessingTimeTimer, out);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext context, Collector<byte[]> out) throws IOException {
        windows.onTimer(timestamp, out);
    }

    interface Encoder<T> {
        byte[] encode(T row) throws IOException;
    }

    record Windows<T>(long interval, ValueState<T> pending, ValueState<Long> end,
                      BiFunction<T, UsageEventV1, T> process, Encoder<T> encoder) {
        static Windows<UserHourlyUsage> hourly(long interval, ValueState<UserHourlyUsage> pending,
                                              ValueState<Long> end, int id) {
            var wire = new AvroWire<>(id, UsageUserHourlyDeltaV1.class);
            return new Windows<>(interval, pending, end, UserHourlyUsage::process,
                    row -> wire.encode(UsageProjection.toDelta(row)));
        }

        static Windows<UserDailyUsage> daily(long interval, ValueState<UserDailyUsage> pending,
                                            ValueState<Long> end, int id) {
            var wire = new AvroWire<>(id, UsageUserDailyDeltaV1.class);
            return new Windows<>(interval, pending, end, UserDailyUsage::process,
                    row -> wire.encode(UsageProjection.toDelta(row)));
        }

        void add(UsageEventV1 event, long now, LongConsumer schedule, Collector<byte[]> out) throws IOException {
            T previous = pending.value();
            Long deadline = end.value();
            // A busy operator can receive the next window's first event before the old timer fires.
            // Savepoints from the per-key timer implementation also have no stored deadline.
            if (previous != null && (deadline == null || now >= deadline)) {
                emit(previous, out);
                previous = null;
            }
            T next = process.apply(previous, event);
            if (previous == null) {
                long boundary = now - Math.floorMod(now, interval) + interval;
                end.update(boundary);
                schedule.accept(boundary);
            }
            pending.update(next);
        }

        void onTimer(long timestamp, Collector<byte[]> out) throws IOException {
            Long deadline = end.value();
            if (deadline != null && timestamp != deadline) {
                return; // A delayed timer must never flush the next window.
            }
            T aggregate = pending.value();
            if (aggregate != null) {
                emit(aggregate, out);
                pending.clear();
                end.clear();
            }
        }

        private void emit(T aggregate, Collector<byte[]> out) throws IOException {
            out.collect(encoder.encode(aggregate));
        }
    }
}
