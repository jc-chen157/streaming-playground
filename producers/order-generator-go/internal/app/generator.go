package app

import (
	"bytes"
	"fmt"
	"math/rand"
	"time"
)

type Generator struct {
	random *rand.Rand
}

func NewGenerator(seed int64) *Generator {
	return &Generator{random: rand.New(rand.NewSource(seed))}
}

func (generator *Generator) Order(at time.Time) OrderCreatedV1 {
	categories := []string{"beverages", "books", "electronics", "home"}
	category := categories[generator.random.Intn(len(categories))]
	quantity := int32(generator.random.Intn(3) + 1)
	price := int64((generator.random.Intn(90) + 10) * 100)
	return OrderCreatedV1{
		SchemaVersion: 1,
		EventID:       generator.uuid(),
		OrderID:       generator.uuid(),
		CustomerID:    generator.uuid(),
		OccurredAt:    at.UTC().UnixMilli(),
		Currency:      "CAD",
		Items: []OrderItem{{
			ProductID:      fmt.Sprintf("%s-%03d", category, generator.random.Intn(100)),
			Category:       category,
			Quantity:       quantity,
			UnitPriceMinor: price,
		}},
	}
}

func (generator *Generator) uuid() string {
	data := make([]byte, 16)
	if _, err := generator.random.Read(data); err != nil {
		panic(err)
	}
	value, err := UUIDFromReader(bytes.NewReader(data))
	if err != nil {
		panic(err)
	}
	return value
}
