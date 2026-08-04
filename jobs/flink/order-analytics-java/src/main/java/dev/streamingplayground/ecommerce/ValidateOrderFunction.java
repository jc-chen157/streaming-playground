package dev.streamingplayground.ecommerce;

import dev.streamingplayground.ecommerce.avro.OrderCreatedV1;
import dev.streamingplayground.ecommerce.avro.OrderRejectedV1;
import java.time.Instant;
import java.util.Optional;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

final class ValidateOrderFunction extends ProcessFunction<OrderCreatedV1, OrderCreatedV1> {
    private final OutputTag<OrderRejectedV1> rejectedTag;
    private final String sourceTopic;
    private transient Counter accepted;
    private transient Counter rejected;

    ValidateOrderFunction(OutputTag<OrderRejectedV1> rejectedTag, String sourceTopic) {
        this.rejectedTag = rejectedTag;
        this.sourceTopic = sourceTopic;
    }

    @Override
    public void open(OpenContext openContext) {
        accepted = getRuntimeContext().getMetricGroup().addGroup("business").counter("ordersAccepted");
        rejected = getRuntimeContext().getMetricGroup().addGroup("business").counter("ordersRejected");
    }

    @Override
    public void processElement(OrderCreatedV1 order, Context context, Collector<OrderCreatedV1> output) {
        Optional<String> reason = OrderValidator.rejectionReason(order);
        if (reason.isEmpty()) {
            accepted.inc();
            output.collect(order);
            return;
        }

        rejected.inc();
        context.output(rejectedTag, OrderRejectedV1.newBuilder()
                .setSchemaVersion(1)
                .setEventId(order.getEventId())
                .setOrderId(order.getOrderId())
                .setReason(reason.orElseThrow())
                .setRejectedAt(Instant.now())
                .setSourceTopic(sourceTopic)
                .build());
    }
}
