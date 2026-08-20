package tracing

import (
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// WrapHandler instruments an HTTP handler so every request gets a server
// span, linked automatically to whatever trace context (if any) the caller
// sent in over the wire -- this is what lets a trace started at the gateway
// continue through order-service and into its RabbitMQ publish.
func WrapHandler(operation string, next http.Handler) http.Handler {
	return otelhttp.NewHandler(next, operation)
}

// WrapTransport instruments an outbound HTTP RoundTripper (used by the
// gateway's reverse proxy) so client spans are created and trace headers are
// injected into the request sent to the backend.
func WrapTransport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return otelhttp.NewTransport(base)
}
