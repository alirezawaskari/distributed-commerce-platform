package main

import (
	"context"
	"embed"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/config"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/health"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/httpmw"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/idempotency"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/logging"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/metrics"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/postgres"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/rabbitmq"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/shutdown"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/tracing"
	"github.com/alirezawaskari/distributed-commerce-platform/services/payment-service/internal/consumers"
	"github.com/alirezawaskari/distributed-commerce-platform/services/payment-service/internal/events"
	"github.com/alirezawaskari/distributed-commerce-platform/services/payment-service/internal/processor"
	"github.com/alirezawaskari/distributed-commerce-platform/services/payment-service/internal/repository"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

const serviceName = "payment-service"

func main() {
	logger := logging.New(serviceName)
	ctx := context.Background()

	shutdownTracing, err := tracing.Init(ctx, serviceName, config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""))
	if err != nil {
		logger.Error("tracing init failed", "error", err)
	}

	m := metrics.New(serviceName)

	pool, err := postgres.Connect(ctx, config.String("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/payments?sslmode=disable"))
	if err != nil {
		panic(err)
	}
	if err := postgres.Migrate(ctx, pool, migrationsFS, "migrations"); err != nil {
		panic(err)
	}

	amqpConn, err := rabbitmq.Dial(ctx, config.String("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"), logger)
	if err != nil {
		panic(err)
	}
	ch, err := amqpConn.Channel()
	if err != nil {
		panic(err)
	}
	if err := rabbitmq.DeclareTopology(ch, []rabbitmq.QueueSpec{
		{Name: consumers.QueueOrderCreated, RoutingKeys: []string{consumers.RoutingKeyOrderCreated}},
	}); err != nil {
		panic(err)
	}
	_ = ch.Close()

	publisher := rabbitmq.NewPublisher(amqpConn, m, logger)
	evtPublisher := events.NewPublisher(publisher)
	repo := repository.NewPaymentRepository()
	idemStore := idempotency.NewStore(pool)

	simulator := processor.NewSimulator(
		parseRate(config.String("PAYMENT_TRANSIENT_ERROR_RATE", "0.10")),
		parseRate(config.String("PAYMENT_DECLINE_RATE", "0.10")),
		config.Duration("PAYMENT_GATEWAY_LATENCY", 150*time.Millisecond),
	)

	handler := consumers.NewOrderCreatedHandler(repo, idemStore, simulator, evtPublisher, m, logger)

	consumeCtx, cancelConsume := context.WithCancel(ctx)
	go func() {
		if err := rabbitmq.Consume(consumeCtx, amqpConn, m, logger, rabbitmq.ConsumerOptions{
			Queue: consumers.QueueOrderCreated, MaxAttempts: 5,
		}, handler.Handle); err != nil {
			logger.Error("order.created consumer stopped", "error", err)
		}
	}()

	healthHandler := health.New()
	healthHandler.Register("postgres", func(ctx context.Context) error { return pool.Ping(ctx) })
	healthHandler.Register("rabbitmq", amqpConn.Ping)

	router := chi.NewRouter()
	router.Use(httpmw.CorrelationID)
	router.Use(httpmw.Metrics(m, func(r *http.Request) string { return r.URL.Path }))
	router.Get("/healthz/live", healthHandler.Live)
	router.Get("/healthz/ready", healthHandler.Ready)
	router.Handle("/metrics", m.Handler())

	httpAddr := ":" + config.String("HTTP_PORT", "8083")
	httpServer := &http.Server{Addr: httpAddr, Handler: tracing.WrapHandler(serviceName, router)}
	go func() {
		logger.Info("http server listening", "addr", httpAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server failed", "error", err)
		}
	}()

	shutdown.WaitForSignal(logger, 15*time.Second,
		func(ctx context.Context) error { return httpServer.Shutdown(ctx) },
		func(ctx context.Context) error { cancelConsume(); return nil },
		func(ctx context.Context) error { return amqpConn.Close() },
		func(ctx context.Context) error { pool.Close(); return nil },
		func(ctx context.Context) error { return shutdownTracing(ctx) },
	)
}

func parseRate(s string) float64 {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0
	}
	return f
}
