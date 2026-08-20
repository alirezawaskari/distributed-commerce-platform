package resilience

import (
	"context"
	"time"
)

// WithTimeout runs fn under a bounded context deadline, the third leg of the
// retry/breaker/timeout trio: a hung dependency must not hang its caller forever.
func WithTimeout[T any](ctx context.Context, d time.Duration, fn func(ctx context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	return fn(ctx)
}
