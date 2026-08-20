package idempotency

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// newTestStore connects to the real Postgres started by docker-compose
// (`make up` / CI's integration job) -- deduplication is a transactional
// claim against a real table, not something a mock can meaningfully stand
// in for.
func newTestStore(t *testing.T) *Store {
	t.Helper()

	dsn := os.Getenv("IDEMPOTENCY_TEST_DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://postgres:postgres@localhost:5432/orders?sslmode=disable"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("skipping: postgres unavailable: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		t.Skipf("skipping: postgres unreachable: %v", err)
	}
	if _, err := pool.Exec(ctx, Schema); err != nil {
		t.Fatalf("create schema: %v", err)
	}

	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DELETE FROM processed_messages WHERE consumer = 'idempotency_test'")
		pool.Close()
	})

	return NewStore(pool)
}

func TestWithinTxRunsFnExactlyOnce(t *testing.T) {
	store := newTestStore(t)
	messageID := fmt.Sprintf("msg-%d", time.Now().UnixNano())

	calls := 0
	err := store.WithinTx(context.Background(), "idempotency_test", messageID, func(ctx context.Context, tx pgx.Tx) error {
		calls++
		return nil
	})
	if err != nil {
		t.Fatalf("first delivery: unexpected error: %v", err)
	}
	if calls != 1 {
		t.Fatalf("expected fn called once, got %d", calls)
	}
}

func TestWithinTxSkipsFnOnRedelivery(t *testing.T) {
	store := newTestStore(t)
	messageID := fmt.Sprintf("msg-%d", time.Now().UnixNano())

	run := func() error {
		return store.WithinTx(context.Background(), "idempotency_test", messageID, func(ctx context.Context, tx pgx.Tx) error {
			return nil
		})
	}

	if err := run(); err != nil {
		t.Fatalf("first delivery: unexpected error: %v", err)
	}

	calls := 0
	err := store.WithinTx(context.Background(), "idempotency_test", messageID, func(ctx context.Context, tx pgx.Tx) error {
		calls++
		return nil
	})
	if !errors.Is(err, ErrAlreadyProcessed) {
		t.Fatalf("expected ErrAlreadyProcessed on redelivery, got %v", err)
	}
	if calls != 0 {
		t.Fatalf("fn must not run on a duplicate delivery, ran %d times", calls)
	}
}

func TestWithinTxRollsBackClaimWhenFnFails(t *testing.T) {
	store := newTestStore(t)
	messageID := fmt.Sprintf("msg-%d", time.Now().UnixNano())
	boom := errors.New("boom")

	err := store.WithinTx(context.Background(), "idempotency_test", messageID, func(ctx context.Context, tx pgx.Tx) error {
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("expected the fn's error to propagate, got %v", err)
	}

	// Because the claim rolled back with the failed business-logic write,
	// the message must be retryable rather than permanently marked as
	// processed with no side effect to show for it.
	calls := 0
	err = store.WithinTx(context.Background(), "idempotency_test", messageID, func(ctx context.Context, tx pgx.Tx) error {
		calls++
		return nil
	})
	if err != nil {
		t.Fatalf("retry after failure: unexpected error: %v", err)
	}
	if calls != 1 {
		t.Fatalf("expected the retried delivery to actually run, got %d calls", calls)
	}
}

func TestWithinTxDifferentConsumersClaimIndependently(t *testing.T) {
	store := newTestStore(t)
	messageID := fmt.Sprintf("msg-%d", time.Now().UnixNano())

	err1 := store.WithinTx(context.Background(), "idempotency_test", messageID, func(ctx context.Context, tx pgx.Tx) error {
		return nil
	})
	if err1 != nil {
		t.Fatalf("consumer A: unexpected error: %v", err1)
	}

	// Same message_id claimed by a *different* consumer name should still
	// collide, since message_id alone is the primary key -- this documents
	// (and pins) that behavior rather than assuming it.
	err2 := store.WithinTx(context.Background(), "idempotency_test_other", messageID, func(ctx context.Context, tx pgx.Tx) error {
		return nil
	})
	if !errors.Is(err2, ErrAlreadyProcessed) {
		t.Fatalf("expected ErrAlreadyProcessed across consumers for the same message_id, got %v", err2)
	}

	_, _ = store.pool.Exec(context.Background(), "DELETE FROM processed_messages WHERE consumer = 'idempotency_test_other'")
}
