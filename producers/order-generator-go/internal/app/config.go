package app

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	HTTPAddress     string
	KafkaBrokers    []string
	OrdersTopic     string
	RegistryURL     string
	RegistrySubject string
	AvroSchemaPath  string
	OTLPEndpoint    string
	DemoSeed        int64
}

func ConfigFromEnv() (Config, error) {
	seed, err := strconv.ParseInt(envOrDefault("DEMO_SEED", "366"), 10, 64)
	if err != nil {
		return Config{}, fmt.Errorf("parse DEMO_SEED: %w", err)
	}

	brokers := strings.Split(envOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"), ",")
	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
		if brokers[i] == "" {
			return Config{}, fmt.Errorf("KAFKA_BOOTSTRAP_SERVERS contains an empty broker")
		}
	}

	return Config{
		HTTPAddress:     envOrDefault("HTTP_ADDRESS", ":8088"),
		KafkaBrokers:    brokers,
		OrdersTopic:     envOrDefault("ORDERS_TOPIC", "ecommerce.orders.v1"),
		RegistryURL:     strings.TrimRight(envOrDefault("SCHEMA_REGISTRY_URL", "http://localhost:8085/apis/ccompat/v7"), "/"),
		RegistrySubject: envOrDefault("SCHEMA_REGISTRY_SUBJECT", "ecommerce.orders.v1-value"),
		AvroSchemaPath:  envOrDefault("AVRO_SCHEMA_PATH", "../../contracts/ecommerce/order-created-v1.avsc"),
		OTLPEndpoint:    strings.TrimRight(envOrDefault("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318"), "/"),
		DemoSeed:        seed,
	}, nil
}

func envOrDefault(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}
