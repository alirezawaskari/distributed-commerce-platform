package main

import (
	"context"
	"embed"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"google.golang.org/grpc"
	grpchealth "google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/config"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/genproto/userpb"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/health"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/httpmw"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/logging"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/metrics"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/postgres"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/rabbitmq"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/rediscache"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/shutdown"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/tracing"
	"github.com/alirezawaskari/distributed-commerce-platform/services/user-service/internal/events"
	"github.com/alirezawaskari/distributed-commerce-platform/services/user-service/internal/grpcapi"
	"github.com/alirezawaskari/distributed-commerce-platform/services/user-service/internal/httpapi"
	"github.com/alirezawaskari/distributed-commerce-platform/services/user-service/internal/repository"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

const serviceName = "user-service"

func main() {
	logger := logging.New(serviceName)
	ctx := context.Background()

	shutdownTracing, err := tracing.Init(ctx, serviceName, config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""))
	if err != nil {
		logger.Error("tracing init failed", "error", err)
	}

	m := metrics.New(serviceName)

	pool, err := postgres.Connect(ctx, config.String("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/users?sslmode=disable"))
	if err != nil {
		logger.Error("postgres connect failed", "error", err)
		panic(err)
	}
	if err := postgres.Migrate(ctx, pool, migrationsFS, "migrations"); err != nil {
		logger.Error("migration failed", "error", err)
		panic(err)
	}

	cache := rediscache.Connect(config.String("REDIS_ADDR", "localhost:6379"))

	amqpConn, err := rabbitmq.Dial(ctx, config.String("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"), logger)
	if err != nil {
		logger.Error("rabbitmq dial failed", "error", err)
		panic(err)
	}
	if ch, err := amqpConn.Channel(); err == nil {
		_ = rabbitmq.DeclareTopology(ch, []rabbitmq.QueueSpec{})
		_ = ch.Close()
	}
	publisher := rabbitmq.NewPublisher(amqpConn, m, logger)

	repo := repository.NewUserRepository(pool)
	evtPublisher := events.NewPublisher(publisher)
	handlers := httpapi.NewHandlers(repo, evtPublisher, cache, logger)

	healthHandler := health.New()
	healthHandler.Register("postgres", func(ctx context.Context) error { return pool.Ping(ctx) })
	healthHandler.Register("redis", cache.Ping)
	healthHandler.Register("rabbitmq", amqpConn.Ping)

	router := chi.NewRouter()
	router.Use(httpmw.CorrelationID)
	router.Use(httpmw.Metrics(m, func(r *http.Request) string { return r.URL.Path }))
	router.Get("/healthz/live", healthHandler.Live)
	router.Get("/healthz/ready", healthHandler.Ready)
	router.Handle("/metrics", m.Handler())
	router.Route("/api/v1", handlers.Routes)

	httpAddr := ":" + config.String("HTTP_PORT", "8081")
	httpServer := &http.Server{Addr: httpAddr, Handler: tracing.WrapHandler(serviceName, router)}
	go func() {
		logger.Info("http server listening", "addr", httpAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server failed", "error", err)
		}
	}()

	grpcAddr := ":" + config.String("GRPC_PORT", "9091")
	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		panic(fmt.Errorf("grpc listen: %w", err))
	}
	grpcServer := grpc.NewServer(tracing.WithServerTracing())
	userpb.RegisterUserServiceServer(grpcServer, grpcapi.NewServer(repo))
	grpcHealth := grpchealth.NewServer()
	healthpb.RegisterHealthServer(grpcServer, grpcHealth)
	grpcHealth.SetServingStatus(serviceName, healthpb.HealthCheckResponse_SERVING)
	go func() {
		logger.Info("grpc server listening", "addr", grpcAddr)
		if err := grpcServer.Serve(lis); err != nil {
			logger.Error("grpc server failed", "error", err)
		}
	}()

	shutdown.WaitForSignal(logger, 15*time.Second,
		func(ctx context.Context) error { return httpServer.Shutdown(ctx) },
		func(ctx context.Context) error { grpcServer.GracefulStop(); return nil },
		func(ctx context.Context) error { return amqpConn.Close() },
		func(ctx context.Context) error { return cache.Close() },
		func(ctx context.Context) error { pool.Close(); return nil },
		func(ctx context.Context) error { return shutdownTracing(ctx) },
	)
}
