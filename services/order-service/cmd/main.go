package main

import (
	"context"
	"embed"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	amqp "github.com/rabbitmq/amqp091-go"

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
	"github.com/alirezawaskari/distributed-commerce-platform/services/order-service/internal/consumers"
	"github.com/alirezawaskari/distributed-commerce-platform/services/order-service/internal/events"
	"github.com/alirezawaskari/distributed-commerce-platform/services/order-service/internal/grpcclient"
	"github.com/alirezawaskari/distributed-commerce-platform/services/order-service/internal/httpapi"
	"github.com/alirezawaskari/distributed-commerce-platform/services/order-service/internal/outbox"
	"github.com/alirezawaskari/distributed-commerce-platform/services/order-service/internal/repository"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

const serviceName = "order-service"

func main() {
	logger := logging.New(serviceName)
	ctx := context.Background()

	shutdownTracing, err := tracing.Init(ctx, serviceName, config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""))
	if err != nil {
		logger.Error("tracing init failed", "error", err)
	}

	m := metrics.New(serviceName)

	pool, err := postgres.Connect(ctx, config.String("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/orders?sslmode=disable"))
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
		{Name: consumers.QueueCommands, RoutingKeys: []string{consumers.RoutingKeyOrderConfirm, consumers.RoutingKeyOrderCancel}},
	}); err != nil {
		panic(err)
	}
	_ = ch.Close()

	publisher := rabbitmq.NewPublisher(amqpConn, m, logger)
	repo := repository.NewOrderRepository(pool)
	evtPublisher := events.NewPublisher(publisher)
	idemStore := idempotency.NewStore(pool)

	userClient, closeUserClient, err := grpcclient.NewUserClient(
		config.String("USER_SERVICE_ADDR", "localhost:9091"), m, logger)
	if err != nil {
		panic(err)
	}

	handlers := httpapi.NewHandlers(repo, userClient, logger)

	poller := outbox.NewPoller(pool, publisher, logger)
	pollerCtx, cancelPoller := context.WithCancel(ctx)
	go poller.Run(pollerCtx)

	cmdHandler := consumers.NewCommandHandler(repo, idemStore, evtPublisher, logger)
	consumeCtx, cancelConsume := context.WithCancel(ctx)
	go func() {
		if err := rabbitmq.Consume(consumeCtx, amqpConn, m, logger, rabbitmq.ConsumerOptions{
			Queue: consumers.QueueCommands, MaxAttempts: 5,
		}, func(ctx context.Context, d amqp.Delivery) error {
			switch d.RoutingKey {
			case consumers.RoutingKeyOrderConfirm:
				return cmdHandler.HandleConfirm(ctx, d)
			case consumers.RoutingKeyOrderCancel:
				return cmdHandler.HandleCancel(ctx, d)
			default:
				return nil
			}
		}); err != nil {
			logger.Error("command consumer stopped", "error", err)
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
	router.Route("/api/v1", handlers.Routes)

	httpAddr := ":" + config.String("HTTP_PORT", "8082")
	httpServer := &http.Server{Addr: httpAddr, Handler: tracing.WrapHandler(serviceName, router)}
	go func() {
		logger.Info("http server listening", "addr", httpAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server failed", "error", err)
		}
	}()

	shutdown.WaitForSignal(logger, 15*time.Second,
		func(ctx context.Context) error { return httpServer.Shutdown(ctx) },
		func(ctx context.Context) error { cancelPoller(); return nil },
		func(ctx context.Context) error { cancelConsume(); return nil },
		func(ctx context.Context) error { return closeUserClient() },
		func(ctx context.Context) error { return amqpConn.Close() },
		func(ctx context.Context) error { pool.Close(); return nil },
		func(ctx context.Context) error { return shutdownTracing(ctx) },
	)
}
