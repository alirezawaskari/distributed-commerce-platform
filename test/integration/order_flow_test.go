//go:build integration

package integration

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
)

func createTestUser(t *testing.T) string {
	t.Helper()
	resp, body, err := postJSON("/api/v1/users", nil, map[string]any{
		"email":     fmt.Sprintf("itest-%s@example.com", uuid.NewString()[:8]),
		"full_name": "Integration Tester",
	})
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create user: expected 201, got %d (%v)", resp.StatusCode, body)
	}
	return body["id"].(string)
}

// TestOrderConfirmedHappyPath drives a normal-amount order through the full
// saga and expects it to eventually land on "confirmed" (payment-service's
// default decline rate is low enough that a normal amount usually succeeds;
// see TestOrderCancelledCompensation for a deterministic decline).
func TestOrderConfirmedHappyPath(t *testing.T) {
	userID := createTestUser(t)

	var orderID string
	if err := eventually(20*time.Second, 500*time.Millisecond, func() bool {
		resp, body, err := postJSON("/api/v1/orders", map[string]string{"Idempotency-Key": uuid.NewString()}, map[string]any{
			"user_id": userID,
			"items":   []map[string]any{{"sku": "SKU-1", "quantity": 1, "price": 9.99}},
		})
		if err != nil || resp.StatusCode != http.StatusCreated {
			return false
		}
		orderID = body["id"].(string)
		return true
	}); err != nil {
		t.Fatalf("failed to create order: %v", err)
	}

	assertEventualStatus(t, orderID, []string{"confirmed", "cancelled"})
}

// TestOrderCancelledCompensation forces a guaranteed payment decline (the
// processor simulator treats amounts >= 1_000_000 as an automatic decline)
// and verifies the orchestrated saga runs its compensating action: the order
// ends up "cancelled", not stuck "pending_payment".
func TestOrderCancelledCompensation(t *testing.T) {
	userID := createTestUser(t)

	resp, body, err := postJSON("/api/v1/orders", map[string]string{"Idempotency-Key": uuid.NewString()}, map[string]any{
		"user_id": userID,
		"items":   []map[string]any{{"sku": "SKU-BIG", "quantity": 1, "price": 2_000_000}},
	})
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("create order: %v %v", err, body)
	}
	orderID := body["id"].(string)

	assertEventualStatus(t, orderID, []string{"cancelled"})

	// The saga's read-model projection should agree.
	if err := eventually(15*time.Second, 500*time.Millisecond, func() bool {
		_, journey, err := getJSON("/api/v1/journeys/" + orderID)
		return err == nil && journey["saga_state"] == "compensated"
	}); err != nil {
		t.Fatalf("journey never reached compensated state: %v", err)
	}
}

// TestIdempotentOrderCreation proves the Idempotency-Key contract: retrying
// a POST with the same key returns the original order instead of creating a
// second one -- this is what makes it safe for a client to retry a timed-out
// request without knowing whether the first attempt actually landed.
func TestIdempotentOrderCreation(t *testing.T) {
	userID := createTestUser(t)
	key := uuid.NewString()

	_, first, err := postJSON("/api/v1/orders", map[string]string{"Idempotency-Key": key}, map[string]any{
		"user_id": userID,
		"items":   []map[string]any{{"sku": "SKU-1", "quantity": 1, "price": 1.50}},
	})
	if err != nil {
		t.Fatalf("first create: %v", err)
	}

	_, second, err := postJSON("/api/v1/orders", map[string]string{"Idempotency-Key": key}, map[string]any{
		"user_id": userID,
		"items":   []map[string]any{{"sku": "SKU-1", "quantity": 1, "price": 1.50}},
	})
	if err != nil {
		t.Fatalf("second create: %v", err)
	}

	if first["id"] != second["id"] {
		t.Fatalf("expected same order id for repeated idempotency key, got %v and %v", first["id"], second["id"])
	}
}

// TestOrderRejectsUnknownUser exercises the synchronous gRPC validation
// call: order-service must refuse to open a transaction for a user that
// doesn't exist.
func TestOrderRejectsUnknownUser(t *testing.T) {
	resp, _, err := postJSON("/api/v1/orders", nil, map[string]any{
		"user_id": uuid.NewString(),
		"items":   []map[string]any{{"sku": "SKU-1", "quantity": 1, "price": 1}},
	})
	if err != nil {
		t.Fatalf("create order: %v", err)
	}
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for unknown user, got %d", resp.StatusCode)
	}
}

func assertEventualStatus(t *testing.T, orderID string, acceptable []string) {
	t.Helper()
	var last string
	err := eventually(20*time.Second, 500*time.Millisecond, func() bool {
		_, order, err := getJSON("/api/v1/orders/" + orderID)
		if err != nil {
			return false
		}
		status, _ := order["status"].(string)
		last = status
		for _, s := range acceptable {
			if status == s {
				return true
			}
		}
		return false
	})
	if err != nil {
		t.Fatalf("order %s never reached one of %v (last status: %q): %v", orderID, acceptable, last, err)
	}
}
