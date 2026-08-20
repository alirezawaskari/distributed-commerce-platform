package main

import (
	"context"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/config"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/health"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/httpmw"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/logging"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/metrics"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/shutdown"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/tracing"
	"github.com/alirezawaskari/distributed-commerce-platform/services/gateway/internal/proxy"
	"github.com/alirezawaskari/distributed-commerce-platform/services/gateway/internal/ratelimit"
)

const serviceName = "gateway"

func main() {
	logger := logging.New(serviceName)
	ctx := context.Background()

	shutdownTracing, err := tracing.Init(ctx, serviceName, config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""))
	if err != nil {
		logger.Error("tracing init failed", "error", err)
	}

	m := metrics.New(serviceName)

	backendTimeout := config.Duration("BACKEND_TIMEOUT", 5*time.Second)
	userBackend, err := proxy.NewBackend("user-service", config.String("USER_SERVICE_URL", "http://localhost:8081"), backendTimeout, m, logger)
	if err != nil {
		panic(err)
	}
	orderBackend, err := proxy.NewBackend("order-service", config.String("ORDER_SERVICE_URL", "http://localhost:8082"), backendTimeout, m, logger)
	if err != nil {
		panic(err)
	}
	eventProcessorBackend, err := proxy.NewBackend("event-processor", config.String("EVENT_PROCESSOR_URL", "http://localhost:8085"), backendTimeout, m, logger)
	if err != nil {
		panic(err)
	}

	limiter := ratelimit.New(float64(config.Int("RATE_LIMIT_RPS", 20)), config.Int("RATE_LIMIT_BURST", 40))

	healthHandler := health.New()

	router := chi.NewRouter()
	router.Use(httpmw.CorrelationID)
	router.Use(httpmw.Metrics(m, func(r *http.Request) string { return routeLabel(r) }))
	router.Use(limiter.Middleware)

	router.Get("/healthz/live", healthHandler.Live)
	router.Get("/healthz/ready", healthHandler.Ready)
	router.Handle("/metrics", m.Handler())

	router.Route("/api/v1/users", func(r chi.Router) { r.Handle("/*", userBackend) })
	router.Route("/api/v1/orders", func(r chi.Router) { r.Handle("/*", orderBackend) })
	router.Route("/api/v1/journeys", func(r chi.Router) { r.Handle("/*", eventProcessorBackend) })

	addr := ":" + config.String("HTTP_PORT", "8080")
	server := &http.Server{Addr: addr, Handler: tracing.WrapHandler(serviceName, router)}
	go func() {
		logger.Info("gateway listening", "addr", addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("gateway server failed", "error", err)
		}
	}()

	shutdown.WaitForSignal(logger, 15*time.Second,
		func(ctx context.Context) error { return server.Shutdown(ctx) },
		func(ctx context.Context) error { return shutdownTracing(ctx) },
	)
}

func routeLabel(r *http.Request) string {
	return r.Method + " " + r.URL.Path
}
