package app

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestValidateOrder(t *testing.T) {
	valid := OrderInput{
		Currency: "CAD",
		Items:    []OrderItem{{ProductID: "coffee", Category: "beverages", Quantity: 2, UnitPriceMinor: 1299}},
	}.Event(time.Unix(100, 0))

	tests := []struct {
		name    string
		mutate  func(*OrderCreatedV1)
		wantErr string
	}{
		{name: "valid"},
		{name: "currency required", mutate: func(order *OrderCreatedV1) { order.Currency = "" }, wantErr: "currency is required"},
		{name: "items required", mutate: func(order *OrderCreatedV1) { order.Items = nil }, wantErr: "at least one item is required"},
		{name: "positive quantity", mutate: func(order *OrderCreatedV1) { order.Items[0].Quantity = 0 }, wantErr: "quantity must be positive"},
		{name: "positive price", mutate: func(order *OrderCreatedV1) { order.Items[0].UnitPriceMinor = 0 }, wantErr: "unitPriceMinor must be positive"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			order := valid
			order.Items = append([]OrderItem(nil), valid.Items...)
			if test.mutate != nil {
				test.mutate(&order)
			}
			err := ValidateOrder(order)
			if test.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, test.wantErr)
		})
	}
}
