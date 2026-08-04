package dev.streamingplayground.ecommerce;

import java.io.Serializable;

record CategoryContribution(
        String category,
        String currency,
        long orderCount,
        long itemCount,
        long revenueMinor) implements Serializable {}

