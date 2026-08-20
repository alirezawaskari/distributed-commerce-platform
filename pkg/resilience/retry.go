// Package resilience implements the cross-cutting fault-tolerance primitives
// used throughout the platform: bounded exponential-backoff retry and a
// circuit breaker wrapper around sony/gobreaker. Kept dependency-light and
// explicit on purpose -- these are the exact mechanisms a reviewer will read
// to understand how the system survives partial failure.
package resilience

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"time"
)

// RetryConfig controls exponential backoff with jitter.
type RetryConfig struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
}

func DefaultRetryConfig() RetryConfig {
	return RetryConfig{MaxAttempts: 5, BaseDelay: 100 * time.Millisecond, MaxDelay: 5 * time.Second}
}

// ErrPermanent wraps an error to signal Retry should stop immediately instead
// of burning through remaining attempts (e.g. a 4xx validation failure).
type ErrPermanent struct{ Err error }

func (e *ErrPermanent) Error() string { return e.Err.Error() }
func (e *ErrPermanent) Unwrap() error { return e.Err }

func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &ErrPermanent{Err: err}
}

// OnRetry is invoked before each retry sleep, useful for metrics/logging.
type OnRetry func(attempt int, err error, delay time.Duration)

// Do runs fn with exponential backoff + full jitter until it succeeds, the
// context is cancelled, a permanent error is returned, or attempts are exhausted.
func Do(ctx context.Context, cfg RetryConfig, onRetry OnRetry, fn func(ctx context.Context) error) error {
	var lastErr error
	for attempt := 1; attempt <= cfg.MaxAttempts; attempt++ {
		err := fn(ctx)
		if err == nil {
			return nil
		}
		lastErr = err

		var perm *ErrPermanent
		if errors.As(err, &perm) {
			return perm.Err
		}
		if attempt == cfg.MaxAttempts {
			break
		}

		delay := backoff(cfg, attempt)
		if onRetry != nil {
			onRetry(attempt, err, delay)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return lastErr
}

func backoff(cfg RetryConfig, attempt int) time.Duration {
	exp := float64(cfg.BaseDelay) * math.Pow(2, float64(attempt-1))
	if exp > float64(cfg.MaxDelay) {
		exp = float64(cfg.MaxDelay)
	}
	// full jitter: uniform(0, exp)
	return time.Duration(rand.Float64() * exp)
}
