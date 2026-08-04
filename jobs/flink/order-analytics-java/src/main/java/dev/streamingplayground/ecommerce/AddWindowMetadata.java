package dev.streamingplayground.ecommerce;

import dev.streamingplayground.ecommerce.avro.OrderAnalyticsV1;
import java.time.Instant;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

final class AddWindowMetadata extends ProcessWindowFunction<CategoryTotals, OrderAnalyticsV1, String, TimeWindow> {
    @Override
    public void process(String key, Context context, Iterable<CategoryTotals> totals, Collector<OrderAnalyticsV1> output) {
        CategoryTotals total = totals.iterator().next();
        output.collect(OrderAnalyticsV1.newBuilder()
                .setSchemaVersion(1)
                .setWindowStart(Instant.ofEpochMilli(context.window().getStart()))
                .setWindowEnd(Instant.ofEpochMilli(context.window().getEnd()))
                .setCategory(total.category())
                .setCurrency(total.currency())
                .setOrderCount(total.orderCount())
                .setItemCount(total.itemCount())
                .setRevenueMinor(total.revenueMinor())
                .build());
    }
}

