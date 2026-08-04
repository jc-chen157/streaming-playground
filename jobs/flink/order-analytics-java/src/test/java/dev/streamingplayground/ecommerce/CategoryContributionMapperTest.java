package dev.streamingplayground.ecommerce;

import static org.assertj.core.api.Assertions.assertThat;

import dev.streamingplayground.ecommerce.avro.OrderCreatedV1;
import dev.streamingplayground.ecommerce.avro.OrderItemV1;
import java.util.ArrayList;
import org.junit.jupiter.api.Test;

class CategoryContributionMapperTest {
    @Test
    void combinesItemsInTheSameCategoryWithoutDoubleCountingTheOrder() {
        OrderCreatedV1 order = OrderCreatedV1.newBuilder(OrderFixtures.validOrder()).build();
        var items = new ArrayList<>(order.getItems());
        items.add(OrderItemV1.newBuilder()
                .setProductId("tea-1")
                .setCategory("beverages")
                .setQuantity(1)
                .setUnitPriceMinor(500)
                .build());
        order = OrderCreatedV1.newBuilder(order).setItems(items).build();

        assertThat(CategoryContributionMapper.contributions(order))
                .containsExactly(new CategoryContribution("beverages", "CAD", 1, 3, 3098));
    }

    @Test
    void emitsOneContributionPerCategory() {
        OrderCreatedV1 order = OrderCreatedV1.newBuilder(OrderFixtures.validOrder()).build();
        var items = new ArrayList<>(order.getItems());
        items.add(OrderItemV1.newBuilder()
                .setProductId("book-1")
                .setCategory("books")
                .setQuantity(1)
                .setUnitPriceMinor(2500)
                .build());
        order = OrderCreatedV1.newBuilder(order).setItems(items).build();

        assertThat(CategoryContributionMapper.contributions(order))
                .containsExactly(
                        new CategoryContribution("beverages", "CAD", 1, 2, 2598),
                        new CategoryContribution("books", "CAD", 1, 1, 2500));
    }
}
