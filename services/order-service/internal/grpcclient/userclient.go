// Package grpcclient holds the one synchronous cross-service call in the
// platform: order-service asking user-service "does this user exist and are
// they active" before it will accept an order. Because this call sits
// directly in the request path, it is wrapped in all three resilience
// primitives -- timeout, retry, circuit breaker -- so a struggling
// user-service degrades order-service gracefully instead of hanging it.
package grpcclient

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/sony/gobreaker/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/genproto/userpb"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/metrics"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/resilience"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/tracing"
)

var (
	// ErrUserUnavailable means the call itself couldn't be completed
	// (timeout, connection failure, breaker open) -- the caller should
	// respond 503 and let the client retry.
	ErrUserUnavailable = fmt.Errorf("user-service unavailable")
	// ErrUserNotFound is an authoritative business answer, not a failure --
	// the caller should respond 422/404, not retry, and it must never count
	// toward tripping the circuit breaker.
	ErrUserNotFound = fmt.Errorf("user not found")
)

type UserClient struct {
	client  userpb.UserServiceClient
	breaker *resilience.Breaker[*userpb.GetUserResponse]
	metrics *metrics.Metrics
	logger  *slog.Logger
}

func NewUserClient(target string, m *metrics.Metrics, logger *slog.Logger) (*UserClient, func() error, error) {
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()), tracing.WithClientTracing())
	if err != nil {
		return nil, nil, fmt.Errorf("dial user-service: %w", err)
	}
	// grpc.NewClient connects lazily on the first RPC by design, which would
	// otherwise make the very first order request pay for TCP+HTTP/2
	// handshake inside its retry budget. Warm the connection here instead,
	// bounded so a genuinely unreachable user-service doesn't block startup.
	warmCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn.Connect()
	for {
		state := conn.GetState()
		if state == connectivity.Ready {
			break
		}
		if !conn.WaitForStateChange(warmCtx, state) {
			logger.Warn("user-service connection not ready after warm-up window, continuing anyway", "target", target, "state", state.String())
			break
		}
	}

	uc := &UserClient{
		client:  userpb.NewUserServiceClient(conn),
		metrics: m,
		logger:  logger,
	}
	uc.breaker = resilience.NewBreaker[*userpb.GetUserResponse]("user-service.GetUser", func(name string, from, to gobreaker.State) {
		logger.Warn("circuit breaker state changed", "breaker", name, "from", from.String(), "to", to.String())
		m.CircuitBreakerState.WithLabelValues(name).Set(resilience.StateGauge(to))
	}, func(err error) bool {
		// A confirmed "user not found" is the service working correctly, not
		// a failure -- it must not count toward tripping the breaker.
		return err == nil || errors.Is(err, ErrUserNotFound)
	})
	return uc, conn.Close, nil
}

// GetUser validates a user with a 2s timeout per attempt, up to 3 attempts
// with backoff, all inside a circuit breaker that opens after repeated
// failures so a downed user-service fails order creation fast instead of
// piling up hung goroutines.
func (c *UserClient) GetUser(ctx context.Context, userID string) (*userpb.GetUserResponse, error) {
	resp, err := c.breaker.Execute(ctx, func() (*userpb.GetUserResponse, error) {
		return resilience.WithTimeout(ctx, 6*time.Second, func(ctx context.Context) (*userpb.GetUserResponse, error) {
			var out *userpb.GetUserResponse
			err := resilience.Do(ctx, resilience.RetryConfig{MaxAttempts: 3, BaseDelay: 150 * time.Millisecond, MaxDelay: 1500 * time.Millisecond}, func(attempt int, err error, delay time.Duration) {
				c.metrics.RetryAttempts.WithLabelValues("user-service.GetUser").Inc()
				c.logger.Warn("retrying GetUser", "attempt", attempt, "error", err)
			}, func(ctx context.Context) error {
				callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				resp, err := c.client.GetUser(callCtx, &userpb.GetUserRequest{UserId: userID})
				if err != nil {
					if status.Code(err) == codes.NotFound {
						// Authoritative answer, not a transient failure: stop
						// retrying immediately instead of burning the retry budget.
						return resilience.Permanent(ErrUserNotFound)
					}
					return err
				}
				out = resp
				return nil
			})
			return out, err
		})
	})
	if errors.Is(err, ErrUserNotFound) {
		return nil, ErrUserNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %s", ErrUserUnavailable, err.Error())
	}
	return resp, nil
}
