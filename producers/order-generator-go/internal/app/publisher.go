package app

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
)

type Publisher interface {
	Publish(context.Context, OrderCreatedV1) error
	Ready(context.Context) error
	Close()
}

type KafkaPublisher struct {
	client    *kgo.Client
	topic     string
	schema    avro.Schema
	schemaID  int
	telemetry *Telemetry
}

func NewKafkaPublisher(ctx context.Context, cfg Config, telemetry *Telemetry) (*KafkaPublisher, error) {
	schemaBytes, err := os.ReadFile(cfg.AvroSchemaPath)
	if err != nil {
		return nil, fmt.Errorf("read Avro schema %s: %w", cfg.AvroSchemaPath, err)
	}
	schema, err := avro.Parse(string(schemaBytes))
	if err != nil {
		return nil, fmt.Errorf("parse Avro schema: %w", err)
	}

	registry := NewRegistryClient(cfg.RegistryURL)
	schemaID, err := registry.Register(ctx, cfg.RegistrySubject, schemaBytes)
	if err != nil {
		return nil, err
	}
	if err := registry.SetCompatibility(ctx, cfg.RegistrySubject); err != nil {
		return nil, err
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.KafkaBrokers...),
		kgo.ClientID("order-generator"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordRetries(5),
		kgo.ProducerBatchCompression(kgo.SnappyCompression()),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka client: %w", err)
	}
	publisher := &KafkaPublisher{client: client, topic: cfg.OrdersTopic, schema: schema, schemaID: schemaID, telemetry: telemetry}
	if err := publisher.Ready(ctx); err != nil {
		client.Close()
		return nil, err
	}
	return publisher, nil
}

func (publisher *KafkaPublisher) Publish(ctx context.Context, order OrderCreatedV1) error {
	ctx, span := publisher.telemetry.Tracer.Start(ctx, "kafka.publish.order")
	defer span.End()
	span.SetAttributes(attribute.String("messaging.destination.name", publisher.topic))

	payload, err := avro.Marshal(publisher.schema, order)
	if err != nil {
		publisher.telemetry.RecordPublish(ctx, 0, err)
		span.RecordError(err)
		span.SetStatus(codes.Error, "Avro serialization failed")
		return fmt.Errorf("serialize order %s as Avro: %w", order.EventID, err)
	}
	wire := make([]byte, 5+len(payload))
	binary.BigEndian.PutUint32(wire[1:5], uint32(publisher.schemaID))
	copy(wire[5:], payload)

	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	headers := make([]kgo.RecordHeader, 0, len(carrier))
	for key, value := range carrier {
		headers = append(headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}

	started := time.Now()
	err = publisher.client.ProduceSync(ctx, &kgo.Record{
		Topic:   publisher.topic,
		Key:     []byte(order.OrderID),
		Value:   wire,
		Headers: headers,
	}).FirstErr()
	publisher.telemetry.RecordPublish(ctx, time.Since(started), err)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "Kafka publish failed")
		return fmt.Errorf("publish order %s: %w", order.EventID, err)
	}
	return nil
}

func (publisher *KafkaPublisher) Ready(ctx context.Context) error {
	if err := publisher.client.Ping(ctx); err != nil {
		return fmt.Errorf("ping Kafka: %w", err)
	}
	return nil
}

func (publisher *KafkaPublisher) Close() {
	publisher.client.Close()
}
