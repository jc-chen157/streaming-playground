package dev.streamingplayground.ecommerce;

import org.apache.flink.api.common.functions.AggregateFunction;

final class CategoryAnalyticsAggregate
        implements AggregateFunction<CategoryContribution, CategoryAnalyticsAggregate.Accumulator, CategoryTotals> {

    @Override
    public Accumulator createAccumulator() {
        return new Accumulator();
    }

    @Override
    public Accumulator add(CategoryContribution value, Accumulator accumulator) {
        accumulator.category = value.category();
        accumulator.currency = value.currency();
        accumulator.orderCount = Math.addExact(accumulator.orderCount, value.orderCount());
        accumulator.itemCount = Math.addExact(accumulator.itemCount, value.itemCount());
        accumulator.revenueMinor = Math.addExact(accumulator.revenueMinor, value.revenueMinor());
        return accumulator;
    }

    @Override
    public CategoryTotals getResult(Accumulator accumulator) {
        return new CategoryTotals(
                accumulator.category,
                accumulator.currency,
                accumulator.orderCount,
                accumulator.itemCount,
                accumulator.revenueMinor);
    }

    @Override
    public Accumulator merge(Accumulator first, Accumulator second) {
        if (first.category == null) {
            first.category = second.category;
            first.currency = second.currency;
        }
        first.orderCount = Math.addExact(first.orderCount, second.orderCount);
        first.itemCount = Math.addExact(first.itemCount, second.itemCount);
        first.revenueMinor = Math.addExact(first.revenueMinor, second.revenueMinor);
        return first;
    }

    static final class Accumulator {
        String category;
        String currency;
        long orderCount;
        long itemCount;
        long revenueMinor;
    }
}

