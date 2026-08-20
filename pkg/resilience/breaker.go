package resilience

import (
	"context"
	"time"

	"github.com/sony/gobreaker/v2"
)

// Breaker wraps gobreaker with sensible defaults for a downstream call: trips
// after 5 consecutive failures or a >50% failure ratio over a rolling window
// of at least 10 requests, then probes again after 15s in half-open state.
type Breaker[T any] struct {
	cb *gobreaker.CircuitBreaker[T]
}

type StateChangeFunc func(name string, from, to gobreaker.State)

// NewBreaker builds a breaker for the given operation name. isSuccessful is
// optional and lets callers exclude expected business errors (e.g. "user not
// found") from tripping the breaker -- only infrastructure-shaped failures
// (timeouts, unavailable, connection errors) should count toward opening it.
// If omitted, every non-nil error counts as a failure.
func NewBreaker[T any](name string, onStateChange StateChangeFunc, isSuccessful ...func(error) bool) *Breaker[T] {
	settings := gobreaker.Settings{
		Name:        name,
		MaxRequests: 3,
		Interval:    30 * time.Second,
		Timeout:     15 * time.Second,
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			failureRatio := float64(counts.TotalFailures) / float64(counts.Requests)
			return counts.Requests >= 10 && failureRatio >= 0.5 || counts.ConsecutiveFailures >= 5
		},
	}
	if onStateChange != nil {
		settings.OnStateChange = func(name string, from, to gobreaker.State) {
			onStateChange(name, from, to)
		}
	}
	if len(isSuccessful) > 0 && isSuccessful[0] != nil {
		settings.IsSuccessful = isSuccessful[0]
	}
	return &Breaker[T]{cb: gobreaker.NewCircuitBreaker[T](settings)}
}

func (b *Breaker[T]) Execute(_ context.Context, fn func() (T, error)) (T, error) {
	return b.cb.Execute(fn)
}

func (b *Breaker[T]) State() gobreaker.State {
	return b.cb.State()
}

// StateGauge maps gobreaker.State to the numeric value used by our
// circuit_breaker_state Prometheus gauge (0=closed, 1=half-open, 2=open).
func StateGauge(s gobreaker.State) float64 {
	switch s {
	case gobreaker.StateClosed:
		return 0
	case gobreaker.StateHalfOpen:
		return 1
	default:
		return 2
	}
}
