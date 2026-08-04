package app

import (
	"crypto/rand"
	"fmt"
	"io"
)

func NewUUID() string {
	value, err := UUIDFromReader(rand.Reader)
	if err != nil {
		panic(fmt.Sprintf("read crypto random UUID bytes: %v", err))
	}
	return value
}

func UUIDFromReader(reader io.Reader) (string, error) {
	data := make([]byte, 16)
	if _, err := io.ReadFull(reader, data); err != nil {
		return "", fmt.Errorf("read UUID bytes: %w", err)
	}
	data[6] = (data[6] & 0x0f) | 0x40
	data[8] = (data[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		data[0:4], data[4:6], data[6:8], data[8:10], data[10:16]), nil
}
