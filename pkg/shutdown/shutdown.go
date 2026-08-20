// Package shutdown coordinates graceful termination: stop accepting new work,
// let in-flight work finish within a deadline, then tear down dependencies in
// reverse order of acquisition.
package shutdown

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// Func is a teardown step (HTTP server Shutdown, AMQP channel Close, tracer
// provider Shutdown, ...). Steps run in the order supplied, each bounded by ctx.
type Func func(ctx context.Context) error

// WaitForSignal blocks until SIGINT/SIGTERM, then runs every teardown func
// with a shared deadline, logging (not panicking) on individual failures so
// one stuck dependency doesn't prevent the others from closing.
func WaitForSignal(logger *slog.Logger, timeout time.Duration, steps ...Func) {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	logger.Info("shutdown signal received", "signal", sig.String())

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	for i, step := range steps {
		if err := step(ctx); err != nil {
			logger.Error("shutdown step failed", "index", i, "error", err)
		}
	}
	logger.Info("graceful shutdown complete")
}
