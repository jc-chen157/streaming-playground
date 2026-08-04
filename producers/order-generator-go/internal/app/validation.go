package app

import (
	"errors"
	"fmt"
	"strings"
)

var (
	ErrCurrencyRequired = errors.New("currency is required")
	ErrItemsRequired    = errors.New("at least one item is required")
)

func ValidateOrder(order OrderCreatedV1) error {
	if order.SchemaVersion != 1 {
		return fmt.Errorf("unsupported schema version %d", order.SchemaVersion)
	}
	if strings.TrimSpace(order.EventID) == "" || strings.TrimSpace(order.OrderID) == "" || strings.TrimSpace(order.CustomerID) == "" {
		return errors.New("eventId, orderId, and customerId are required")
	}
	if strings.TrimSpace(order.Currency) == "" {
		return ErrCurrencyRequired
	}
	if len(order.Items) == 0 {
		return ErrItemsRequired
	}
	for index, item := range order.Items {
		if strings.TrimSpace(item.ProductID) == "" || strings.TrimSpace(item.Category) == "" {
			return fmt.Errorf("item %d productId and category are required", index)
		}
		if item.Quantity <= 0 {
			return fmt.Errorf("item %d quantity must be positive", index)
		}
		if item.UnitPriceMinor <= 0 {
			return fmt.Errorf("item %d unitPriceMinor must be positive", index)
		}
	}
	return nil
}
