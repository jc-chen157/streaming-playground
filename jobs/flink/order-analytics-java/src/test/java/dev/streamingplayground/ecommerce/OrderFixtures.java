package dev.streamingplayground.ecommerce;

import dev.streamingplayground.ecommerce.avro.OrderCreatedV1;
import dev.streamingplayground.ecommerce.avro.OrderItemV1;
import java.time.Instant;
import java.util.List;

final class OrderFixtures {
    private OrderFixtures() {}

    static OrderCreatedV1 validOrder() {
        return OrderCreatedV1.newBuilder()
                .setSchemaVersion(1)
                .setEventId("event-1")
                .setOrderId("order-1")
                .setCustomerId("customer-1")
                .setOccurredAt(Instant.parse("2026-08-02T18:00:00Z"))
                .setCurrency("CAD")
                .setItems(List.of(
                        OrderItemV1.newBuilder()
                                .setProductId("coffee-1")
                                .setCategory("beverages")
                                .setQuantity(2)
                                .setUnitPriceMinor(1299)
                                .build()))
                .build();
    }
}

