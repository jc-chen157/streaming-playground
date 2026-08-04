package dev.streamingplayground.ecommerce;

import dev.streamingplayground.ecommerce.avro.OrderCreatedV1;
import dev.streamingplayground.ecommerce.avro.OrderItemV1;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

final class CategoryContributionMapper implements FlatMapFunction<OrderCreatedV1, CategoryContribution> {
    @Override
    public void flatMap(OrderCreatedV1 order, Collector<CategoryContribution> output) {
        contributions(order).forEach(output::collect);
    }

    static List<CategoryContribution> contributions(OrderCreatedV1 order) {
        Map<String, MutableContribution> byCategory = new LinkedHashMap<>();
        for (OrderItemV1 item : order.getItems()) {
            String category = item.getCategory().toString();
            MutableContribution contribution = byCategory.computeIfAbsent(
                    category,
                    ignored -> new MutableContribution(category, order.getCurrency().toString()));
            contribution.itemCount += item.getQuantity();
            contribution.revenueMinor += Math.multiplyExact(item.getQuantity(), item.getUnitPriceMinor());
        }
        return byCategory.values().stream()
                .map(value -> new CategoryContribution(value.category, value.currency, 1, value.itemCount, value.revenueMinor))
                .toList();
    }

    private static final class MutableContribution {
        private final String category;
        private final String currency;
        private long itemCount;
        private long revenueMinor;

        private MutableContribution(String category, String currency) {
            this.category = category;
            this.currency = currency;
        }
    }
}

