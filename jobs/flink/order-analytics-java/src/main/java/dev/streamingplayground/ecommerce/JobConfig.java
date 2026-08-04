package dev.streamingplayground.ecommerce;

record JobConfig(
        String kafkaBootstrapServers,
        String schemaRegistryUrl,
        String ordersTopic,
        String analyticsTopic,
        String dlqTopic) {

    static JobConfig fromEnvironment() {
        return new JobConfig(
                value("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                value("SCHEMA_REGISTRY_URL", "http://localhost:8085/apis/ccompat/v7"),
                value("ORDERS_TOPIC", "ecommerce.orders.v1"),
                value("ANALYTICS_TOPIC", "ecommerce.order-analytics.v1"),
                value("DLQ_TOPIC", "ecommerce.orders.dlq.v1"));
    }

    private static String value(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value.trim();
    }
}

