package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageUserHourlyDeltaV1;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** The first increment starts the key's flush timer. A flushed hour can reopen for late data. */
final class DeltaEmitter extends KeyedProcessFunction<Tuple5<Long, Long, Long, String, Long>,
        Tuple2<Tuple5<Long, Long, Long, String, Long>, long[]>, byte[]> {
    private final long flushMillis;
    private final int outputId;
    private transient ValueState<long[]> pending;
    private transient AvroWire<UsageUserHourlyDeltaV1> wire;

    DeltaEmitter(long flushMillis, int outputId) {
        this.flushMillis = flushMillis;
        this.outputId = outputId;
    }

    @Override
    public void open(OpenContext context) {
        pending = getRuntimeContext().getState(new ValueStateDescriptor<>("increments-v1", long[].class));
        wire = new AvroWire<>(outputId, UsageUserHourlyDeltaV1.class);
    }

    @Override
    public void processElement(Tuple2<Tuple5<Long, Long, Long, String, Long>, long[]> row,
                               Context context, Collector<byte[]> out) throws Exception {
        long[] values = pending.value();
        if (values == null) {
            var timers = context.timerService();
            timers.registerProcessingTimeTimer(timers.currentProcessingTime() + flushMillis);
            values = new long[row.f1.length];
        }
        merge(values, row.f1);
        pending.update(values);
    }

    static void merge(long[] pending, long[] next) {
        for (int i = 0; i < pending.length; i++) {
            pending[i] = Math.addExact(pending[i], next[i]);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext context, Collector<byte[]> out) throws Exception {
        long[] values = pending.value();
        if (values != null) {
            out.collect(wire.encode(UsageProjection.output(context.getCurrentKey(), values)));
            pending.clear();
        }
    }
}
