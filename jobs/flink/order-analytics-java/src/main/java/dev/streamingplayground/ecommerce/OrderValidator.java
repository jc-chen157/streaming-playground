package dev.streamingplayground.ecommerce;

import dev.streamingplayground.ecommerce.avro.OrderCreatedV1;
import dev.streamingplayground.ecommerce.avro.OrderItemV1;
import java.util.Optional;

final class OrderValidator {
    private OrderValidator() {}

    static Optional<String> rejectionReason(OrderCreatedV1 order) {
        if (order.getSchemaVersion() != 1) {
            return Optional.of("unsupported schema version: " + order.getSchemaVersion());
        }
        if (blank(order.getEventId()) || blank(order.getOrderId()) || blank(order.getCustomerId())) {
            return Optional.of("eventId, orderId, and customerId are required");
        }
        if (order.getOccurredAt() == null) {
            return Optional.of("occurredAt is required");
        }
        if (blank(order.getCurrency())) {
            return Optional.of("currency is required");
        }
        if (order.getItems() == null || order.getItems().isEmpty()) {
            return Optional.of("at least one item is required");
        }
        for (int index = 0; index < order.getItems().size(); index++) {
            OrderItemV1 item = order.getItems().get(index);
            if (blank(item.getProductId()) || blank(item.getCategory())) {
                return Optional.of("item " + index + " productId and category are required");
            }
            if (item.getQuantity() <= 0) {
                return Optional.of("item " + index + " quantity must be positive");
            }
            if (item.getUnitPriceMinor() <= 0) {
                return Optional.of("item " + index + " unitPriceMinor must be positive");
            }
        }
        return Optional.empty();
    }

    private static boolean blank(CharSequence value) {
        return value == null || value.toString().isBlank();
    }
}

