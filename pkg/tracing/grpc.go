package tracing

import (
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
)

// ServerHandler / ClientHandler wire OTel spans into gRPC's stats.Handler
// hook so the order-service -> user-service call shows up as a child span of
// whatever request triggered it, the same as the HTTP hops.
func ServerHandler() stats.Handler { return otelgrpc.NewServerHandler() }
func ClientHandler() stats.Handler { return otelgrpc.NewClientHandler() }

func WithServerTracing() grpc.ServerOption {
	return grpc.StatsHandler(ServerHandler())
}

func WithClientTracing() grpc.DialOption {
	return grpc.WithStatsHandler(ClientHandler())
}
