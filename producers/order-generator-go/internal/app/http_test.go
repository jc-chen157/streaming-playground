package app

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/trace"
)

type fakePublisher struct {
	published []OrderCreatedV1
	err       error
}

func (publisher *fakePublisher) Publish(_ context.Context, order OrderCreatedV1) error {
	if publisher.err != nil {
		return publisher.err
	}
	publisher.published = append(publisher.published, order)
	return nil
}

func (publisher *fakePublisher) Ready(context.Context) error { return publisher.err }
func (publisher *fakePublisher) Close()                      {}

func testTelemetry() *Telemetry {
	traces := trace.NewTracerProvider()
	metrics := metric.NewMeterProvider()
	meter := metrics.Meter("test")
	published, _ := meter.Int64Counter("published")
	failed, _ := meter.Int64Counter("failed")
	duration, _ := meter.Float64Histogram("duration")
	return &Telemetry{Tracer: traces.Tracer("test"), published: published, failed: failed, duration: duration, traces: traces, metrics: metrics}
}

func TestOrdersRejectsInvalidInput(t *testing.T) {
	publisher := &fakePublisher{}
	handler := NewHandler(slog.New(slog.NewTextHandler(io.Discard, nil)), publisher, testTelemetry(), 1)
	request := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"currency":"CAD","items":[]}`))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	assert.Equal(t, http.StatusBadRequest, response.Code)
	assert.Empty(t, publisher.published)
}

func TestOrdersPublishesValidInput(t *testing.T) {
	publisher := &fakePublisher{}
	handler := NewHandler(slog.New(slog.NewTextHandler(io.Discard, nil)), publisher, testTelemetry(), 1)
	body := `{"currency":"CAD","items":[{"productId":"coffee","category":"beverages","quantity":2,"unitPriceMinor":1299}]}`
	request := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(body))
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	require.Equal(t, http.StatusAccepted, response.Code)
	if assert.Len(t, publisher.published, 1) {
		assert.Equal(t, "CAD", publisher.published[0].Currency)
		assert.NotEmpty(t, publisher.published[0].EventID)
	}
}
