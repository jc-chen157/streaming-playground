package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

func NewHandler(logger *slog.Logger, publisher Publisher, telemetry *Telemetry, seed int64) http.Handler {
	handler := &handler{logger: logger, publisher: publisher, telemetry: telemetry, generator: NewGenerator(seed), now: time.Now}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", handler.live)
	mux.HandleFunc("GET /health/ready", handler.ready)
	mux.HandleFunc("POST /orders", handler.orders)
	mux.HandleFunc("POST /demo", handler.demo)
	mux.HandleFunc("POST /demo/invalid", handler.invalidDemo)
	return mux
}

type handler struct {
	logger    *slog.Logger
	publisher Publisher
	telemetry *Telemetry
	generator *Generator
	now       func() time.Time
}

func (handler *handler) live(writer http.ResponseWriter, _ *http.Request) {
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ok"})
}

func (handler *handler) ready(writer http.ResponseWriter, request *http.Request) {
	ctx, cancel := context.WithTimeout(request.Context(), 2*time.Second)
	defer cancel()
	if err := handler.publisher.Ready(ctx); err != nil {
		writeError(writer, http.StatusServiceUnavailable, "Kafka is not ready")
		return
	}
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ready"})
}

func (handler *handler) orders(writer http.ResponseWriter, request *http.Request) {
	ctx, span := handler.telemetry.Tracer.Start(request.Context(), "http.post.orders")
	defer span.End()

	var input OrderInput
	decoder := json.NewDecoder(io.LimitReader(request.Body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "invalid JSON")
		writeError(writer, http.StatusBadRequest, "invalid JSON body")
		return
	}
	event := input.Event(handler.now())
	if err := ValidateOrder(event); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "invalid order")
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	span.SetAttributes(attribute.String("messaging.destination.name", "ecommerce.orders.v1"))
	if err := handler.publisher.Publish(ctx, event); err != nil {
		handler.logger.Error("publish order", "error", err)
		writeError(writer, http.StatusServiceUnavailable, "order could not be published")
		return
	}
	writeJSON(writer, http.StatusAccepted, map[string]string{"eventId": event.EventID, "orderId": event.OrderID})
}

func (handler *handler) demo(writer http.ResponseWriter, request *http.Request) {
	count := 10
	if raw := request.URL.Query().Get("count"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > 1000 {
			writeError(writer, http.StatusBadRequest, "count must be between 1 and 1000")
			return
		}
		count = parsed
	}
	for index := 0; index < count; index++ {
		event := handler.generator.Order(handler.now().Add(time.Duration(index) * time.Second))
		if err := handler.publisher.Publish(request.Context(), event); err != nil {
			handler.logger.Error("publish demo order", "index", index, "error", err)
			writeError(writer, http.StatusServiceUnavailable, fmt.Sprintf("published %d of %d orders", index, count))
			return
		}
	}
	writeJSON(writer, http.StatusAccepted, map[string]int{"published": count})
}

func (handler *handler) invalidDemo(writer http.ResponseWriter, request *http.Request) {
	event := handler.generator.Order(handler.now())
	event.Items[0].Quantity = 0
	if err := handler.publisher.Publish(request.Context(), event); err != nil {
		handler.logger.Error("publish invalid demo order", "error", err)
		writeError(writer, http.StatusServiceUnavailable, "invalid demo order could not be published")
		return
	}
	writeJSON(writer, http.StatusAccepted, map[string]string{"eventId": event.EventID})
}

func writeError(writer http.ResponseWriter, status int, message string) {
	writeJSON(writer, status, map[string]string{"error": message})
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	if err := json.NewEncoder(writer).Encode(value); err != nil && !errors.Is(err, http.ErrHandlerTimeout) {
		slog.Default().Error("encode HTTP response", "error", err)
	}
}
