package app

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

type Telemetry struct {
	Tracer    trace.Tracer
	published metric.Int64Counter
	failed    metric.Int64Counter
	duration  metric.Float64Histogram
	traces    *sdktrace.TracerProvider
	metrics   *sdkmetric.MeterProvider
}

func NewTelemetry(ctx context.Context, endpoint string) (*Telemetry, error) {
	res := resource.NewWithAttributes(
		"",
		attribute.String("service.namespace", "streaming-playground"),
		attribute.String("service.name", "order-generator"),
		attribute.String("deployment.environment.name", "local"),
	)

	traceExporter, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint), otlptracehttp.WithInsecure())
	if err != nil {
		return nil, fmt.Errorf("create OTLP trace exporter: %w", err)
	}
	traces := sdktrace.NewTracerProvider(sdktrace.WithBatcher(traceExporter), sdktrace.WithResource(res))

	metricExporter, err := otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(endpoint), otlpmetrichttp.WithInsecure())
	if err != nil {
		_ = traces.Shutdown(ctx)
		return nil, fmt.Errorf("create OTLP metric exporter: %w", err)
	}
	metrics := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter, sdkmetric.WithInterval(5*time.Second))),
		sdkmetric.WithResource(res),
	)

	otel.SetTracerProvider(traces)
	otel.SetMeterProvider(metrics)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))

	meter := metrics.Meter("github.com/streaming-playground/order-generator")
	published, err := meter.Int64Counter("order_generator.orders.published", metric.WithDescription("Successfully published orders"))
	if err != nil {
		return nil, fmt.Errorf("create published counter: %w", err)
	}
	failed, err := meter.Int64Counter("order_generator.orders.failed", metric.WithDescription("Failed order publishes"))
	if err != nil {
		return nil, fmt.Errorf("create failure counter: %w", err)
	}
	duration, err := meter.Float64Histogram("order_generator.kafka.publish.duration", metric.WithUnit("s"), metric.WithDescription("Kafka publish latency"))
	if err != nil {
		return nil, fmt.Errorf("create publish duration histogram: %w", err)
	}

	return &Telemetry{
		Tracer:    traces.Tracer("github.com/streaming-playground/order-generator"),
		published: published,
		failed:    failed,
		duration:  duration,
		traces:    traces,
		metrics:   metrics,
	}, nil
}

func (telemetry *Telemetry) RecordPublish(ctx context.Context, elapsed time.Duration, err error) {
	if elapsed > 0 {
		telemetry.duration.Record(ctx, elapsed.Seconds())
	}
	if err != nil {
		telemetry.failed.Add(ctx, 1)
		return
	}
	telemetry.published.Add(ctx, 1)
}

func (telemetry *Telemetry) Shutdown(ctx context.Context) error {
	metricErr := telemetry.metrics.Shutdown(ctx)
	traceErr := telemetry.traces.Shutdown(ctx)
	if metricErr != nil {
		return fmt.Errorf("shutdown metric provider: %w", metricErr)
	}
	if traceErr != nil {
		return fmt.Errorf("shutdown trace provider: %w", traceErr)
	}
	return nil
}
