//go:build integration

package integration

import (
	"net/http"
	"testing"
)

func TestAllServicesReady(t *testing.T) {
	services := map[string]string{
		"gateway":              "http://localhost:8080",
		"user-service":         "http://localhost:8081",
		"order-service":        "http://localhost:8082",
		"payment-service":      "http://localhost:8083",
		"notification-service": "http://localhost:8084",
		"event-processor":      "http://localhost:8085",
	}
	for name, base := range services {
		t.Run(name, func(t *testing.T) {
			resp, err := httpClient.Get(base + "/healthz/ready")
			if err != nil {
				t.Fatalf("%s readiness check failed: %v", name, err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("%s not ready: status %d", name, resp.StatusCode)
			}
		})
	}
}
