// Package processor simulates a third-party payment gateway. It distinguishes
// two failure modes on purpose, because they demand opposite handling:
//
//   - transient errors (gateway timeout/5xx): safe to retry, so Charge
//     returns a plain error that resilience.Do will retry.
//   - business declines (insufficient funds, card refused): retrying won't
//     help, so Charge wraps them in resilience.Permanent to short-circuit
//     retry and go straight to a PaymentFailedEvent.
package processor

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/resilience"
)

type Simulator struct {
	TransientErrorRate float64
	DeclineRate        float64
	Latency            time.Duration
}

func NewSimulator(transientErrorRate, declineRate float64, latency time.Duration) *Simulator {
	return &Simulator{TransientErrorRate: transientErrorRate, DeclineRate: declineRate, Latency: latency}
}

var ErrGatewayTimeout = errors.New("payment gateway timeout")

// Charge "calls out" to the gateway. amount over 1_000_000 is a magic value
// used by integration tests to force a deterministic decline without
// depending on randomness.
func (s *Simulator) Charge(ctx context.Context, orderID string, amount float64) error {
	select {
	case <-time.After(s.Latency):
	case <-ctx.Done():
		return ctx.Err()
	}

	if amount >= 1_000_000 {
		return resilience.Permanent(fmt.Errorf("card declined: amount exceeds limit"))
	}

	roll := rand.Float64()
	if roll < s.TransientErrorRate {
		return ErrGatewayTimeout
	}
	if roll < s.TransientErrorRate+s.DeclineRate {
		return resilience.Permanent(fmt.Errorf("card declined by issuer"))
	}
	return nil
}
