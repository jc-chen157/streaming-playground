package app

import "time"

type OrderInput struct {
	EventID    string      `json:"eventId"`
	OrderID    string      `json:"orderId"`
	CustomerID string      `json:"customerId"`
	OccurredAt time.Time   `json:"occurredAt"`
	Currency   string      `json:"currency"`
	Items      []OrderItem `json:"items"`
}

type OrderCreatedV1 struct {
	SchemaVersion int         `avro:"schemaVersion"`
	EventID       string      `avro:"eventId"`
	OrderID       string      `avro:"orderId"`
	CustomerID    string      `avro:"customerId"`
	OccurredAt    int64       `avro:"occurredAt"`
	Currency      string      `avro:"currency"`
	Items         []OrderItem `avro:"items"`
}

type OrderItem struct {
	ProductID      string `json:"productId" avro:"productId"`
	Category       string `json:"category" avro:"category"`
	Quantity       int32  `json:"quantity" avro:"quantity"`
	UnitPriceMinor int64  `json:"unitPriceMinor" avro:"unitPriceMinor"`
}

func (input OrderInput) Event(now time.Time) OrderCreatedV1 {
	eventID := input.EventID
	if eventID == "" {
		eventID = NewUUID()
	}
	orderID := input.OrderID
	if orderID == "" {
		orderID = NewUUID()
	}
	customerID := input.CustomerID
	if customerID == "" {
		customerID = NewUUID()
	}
	occurredAt := input.OccurredAt
	if occurredAt.IsZero() {
		occurredAt = now.UTC()
	}
	return OrderCreatedV1{
		SchemaVersion: 1,
		EventID:       eventID,
		OrderID:       orderID,
		CustomerID:    customerID,
		OccurredAt:    occurredAt.UnixMilli(),
		Currency:      input.Currency,
		Items:         input.Items,
	}
}
