package app

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRegistryClientRegister(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		assert.Equal(t, "/subjects/orders-value/versions", request.URL.Path)
		assert.Equal(t, "application/vnd.schemaregistry.v1+json", request.Header.Get("Content-Type"))
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"id":42}`))
	}))
	defer server.Close()

	id, err := NewRegistryClient(server.URL).Register(context.Background(), "orders-value", []byte(`{"type":"record"}`))

	require.NoError(t, err)
	assert.Equal(t, 42, id)
}

func TestRegistryClientRegisterReportsServerError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		http.Error(writer, "incompatible schema", http.StatusConflict)
	}))
	defer server.Close()

	_, err := NewRegistryClient(server.URL).Register(context.Background(), "orders-value", []byte(`{}`))

	assert.ErrorContains(t, err, "status 409")
	assert.ErrorContains(t, err, "incompatible schema")
}
