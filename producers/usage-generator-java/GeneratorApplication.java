package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageEventV1;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

@SpringBootApplication(proxyBeanMethods = false)
@EnableConfigurationProperties(GeneratorApplication.Destination.class)
public class GeneratorApplication {
    @ConfigurationProperties("usage")
    public record Destination(String bootstrap, String registry, String topic, int partitions) {
        public Destination {
            if (bootstrap == null || registry == null || topic == null || partitions < 1) {
                throw new IllegalArgumentException("Provide usage.bootstrap, registry, topic and partitions");
            }
        }
    }

    public static void main(String[] args) {
        var app = new SpringApplication(GeneratorApplication.class);
        app.setDefaultProperties(Map.of("server.address", "127.0.0.1", "server.port", "8090",
                "logging.level.org.apache.kafka", "WARN", "spring.main.banner-mode", "off"));
        app.run(args);
    }

    @Bean
    DefaultKafkaProducerFactory<String, UsageEventV1> producerFactory(Destination destination) throws Exception {
        int schemaId = AvroWire.register(destination.registry(), destination.topic(), UsageEventV1.getClassSchema());
        Map<String, Object> config = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, destination.bootstrap(),
                ProducerConfig.CLIENT_ID_CONFIG, "usage-generator",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000,
                ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
        return new DefaultKafkaProducerFactory<>(config, StringSerializer::new,
                () -> new UsageEventSerializer(schemaId));
    }

    @Bean
    KafkaTemplate<String, UsageEventV1> usageTemplate(DefaultKafkaProducerFactory<String, UsageEventV1> factory) {
        return new KafkaTemplate<>(factory);
    }
}
