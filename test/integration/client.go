//go:build integration

// Package integration exercises the platform through its public gateway
// entrypoint (and, where the point is specifically to prove idempotency at
// the transport layer, RabbitMQ directly) against an already-running
// docker-compose stack. Run with: make integration-test
package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"
)

func gatewayURL() string {
	if v := os.Getenv("GATEWAY_URL"); v != "" {
		return v
	}
	return "http://localhost:8080"
}

func rabbitURL() string {
	if v := os.Getenv("RABBITMQ_URL"); v != "" {
		return v
	}
	return "amqp://platform:platform@localhost:5672/"
}

var httpClient = &http.Client{Timeout: 10 * time.Second}

func postJSON(path string, headers map[string]string, body any) (*http.Response, map[string]any, error) {
	buf, err := json.Marshal(body)
	if err != nil {
		return nil, nil, err
	}
	req, err := http.NewRequest(http.MethodPost, gatewayURL()+path, bytes.NewReader(buf))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()

	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return resp, nil, err
	}
	return resp, out, nil
}

func getJSON(path string) (*http.Response, map[string]any, error) {
	resp, err := httpClient.Get(gatewayURL() + path)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return resp, nil, err
	}
	return resp, out, nil
}

// eventually polls fn until it returns true or the timeout elapses --
// necessary throughout these tests because the platform is eventually
// consistent: there's no synchronous "and now payment is done" signal.
func eventually(timeout, interval time.Duration, fn func() bool) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return nil
		}
		time.Sleep(interval)
	}
	return fmt.Errorf("condition not met within %s", timeout)
}
