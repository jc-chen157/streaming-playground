package dev.streamingplayground.ecommerce;

import dev.streamingplayground.ecommerce.avro.OrderCreatedV1;
import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

final class DeduplicateOrders extends KeyedProcessFunction<String, OrderCreatedV1, OrderCreatedV1> {
    private transient ValueState<Boolean> seen;
    private transient Counter duplicates;

    @Override
    public void open(OpenContext openContext) throws Exception {
        ValueStateDescriptor<Boolean> descriptor = new ValueStateDescriptor<>("seen-event-id", Boolean.class);
        descriptor.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofMinutes(10))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build());
        seen = getRuntimeContext().getState(descriptor);
        duplicates = getRuntimeContext().getMetricGroup().addGroup("business").counter("duplicateOrders");
    }

    @Override
    public void processElement(OrderCreatedV1 order, Context context, Collector<OrderCreatedV1> output) throws Exception {
        if (Boolean.TRUE.equals(seen.value())) {
            duplicates.inc();
            return;
        }
        seen.update(true);
        output.collect(order);
    }
}
