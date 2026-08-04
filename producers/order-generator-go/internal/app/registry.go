package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type RegistryClient struct {
	baseURL string
	client  *http.Client
}

func NewRegistryClient(baseURL string) *RegistryClient {
	return &RegistryClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  &http.Client{Timeout: 10 * time.Second},
	}
}

func (client *RegistryClient) Register(ctx context.Context, subject string, schema []byte) (int, error) {
	payload, err := json.Marshal(map[string]string{"schema": string(schema)})
	if err != nil {
		return 0, fmt.Errorf("encode schema registration: %w", err)
	}
	endpoint := client.baseURL + "/subjects/" + url.PathEscape(subject) + "/versions"
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return 0, fmt.Errorf("create schema registration request: %w", err)
	}
	request.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")

	response, err := client.client.Do(request)
	if err != nil {
		return 0, fmt.Errorf("register schema for %s: %w", subject, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return 0, fmt.Errorf("read registry response: %w", err)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return 0, fmt.Errorf("register schema for %s: status %d: %s", subject, response.StatusCode, strings.TrimSpace(string(body)))
	}

	var result struct {
		ID int `json:"id"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return 0, fmt.Errorf("decode registry response: %w", err)
	}
	if result.ID <= 0 {
		return 0, fmt.Errorf("registry returned invalid schema id %d", result.ID)
	}
	return result.ID, nil
}

func (client *RegistryClient) SetCompatibility(ctx context.Context, subject string) error {
	payload := []byte(`{"compatibility":"BACKWARD_TRANSITIVE"}`)
	endpoint := client.baseURL + "/config/" + url.PathEscape(subject)
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("create compatibility request: %w", err)
	}
	request.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	response, err := client.client.Do(request)
	if err != nil {
		return fmt.Errorf("set compatibility for %s: %w", subject, err)
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 1<<20))
		return fmt.Errorf("set compatibility for %s: status %d: %s", subject, response.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}
