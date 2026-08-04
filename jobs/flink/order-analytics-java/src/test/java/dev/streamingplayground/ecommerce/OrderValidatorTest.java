package dev.streamingplayground.ecommerce;

import static org.assertj.core.api.Assertions.assertThat;

import dev.streamingplayground.ecommerce.avro.OrderCreatedV1;
import dev.streamingplayground.ecommerce.avro.OrderItemV1;
import java.util.List;
import org.junit.jupiter.api.Test;

class OrderValidatorTest {
    @Test
    void acceptsValidOrder() {
        assertThat(OrderValidator.rejectionReason(OrderFixtures.validOrder())).isEmpty();
    }

    @Test
    void rejectsNonPositiveQuantity() {
        OrderCreatedV1 order = OrderCreatedV1.newBuilder(OrderFixtures.validOrder())
                .setItems(List.of(OrderItemV1.newBuilder()
                        .setProductId("coffee-1")
                        .setCategory("beverages")
                        .setQuantity(0)
                        .setUnitPriceMinor(1299)
                        .build()))
                .build();

        assertThat(OrderValidator.rejectionReason(order))
                .contains("item 0 quantity must be positive");
    }

    @Test
    void rejectsUnsupportedSchemaVersion() {
        OrderCreatedV1 order = OrderCreatedV1.newBuilder(OrderFixtures.validOrder())
                .setSchemaVersion(2)
                .build();

        assertThat(OrderValidator.rejectionReason(order))
                .contains("unsupported schema version: 2");
    }
}
