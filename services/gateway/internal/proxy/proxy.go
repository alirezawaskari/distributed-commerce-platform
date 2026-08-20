// Package proxy implements the gateway's resilient reverse proxy: every
// backend gets its own circuit breaker and bounded timeout, and the
// correlation id (and OTel trace context) generated at the edge is forwarded
// as real HTTP headers so it survives the hop to the backend service.
package proxy

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"

	"github.com/sony/gobreaker/v2"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/httpmw"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/logging"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/metrics"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/resilience"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/tracing"
)

type Backend struct {
	Name    string
	Target  *url.URL
	proxy   *httputil.ReverseProxy
	breaker *resilience.Breaker[*http.Response]
	timeout time.Duration
}

func NewBackend(name, rawURL string, timeout time.Duration, m *metrics.Metrics, logger *slog.Logger) (*Backend, error) {
	target, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("parse backend url %s: %w", rawURL, err)
	}

	b := &Backend{Name: name, Target: target, timeout: timeout}
	b.breaker = resilience.NewBreaker[*http.Response](name, func(bname string, from, to gobreaker.State) {
		logger.Warn("circuit breaker state changed", "backend", bname, "from", from.String(), "to", to.String())
		m.CircuitBreakerState.WithLabelValues(bname).Set(resilience.StateGauge(to))
	})

	rp := httputil.NewSingleHostReverseProxy(target)
	rp.Transport = tracing.WrapTransport(nil)
	baseDirector := rp.Director
	rp.Director = func(r *http.Request) {
		baseDirector(r)
		if cid := logging.CorrelationID(r.Context()); cid != "" {
			r.Header.Set(httpmw.CorrelationIDHeader, cid)
		}
	}
	rp.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		logger.Error("proxy error", "backend", name, "error", err)
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":"upstream request failed"}`))
	}
	b.proxy = rp
	return b, nil
}

// ServeHTTP routes the request through the circuit breaker and a per-request
// timeout. A tripped breaker fails fast with 503 instead of piling up
// requests against a backend that's already struggling -- see ADR-0004.
func (b *Backend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), b.timeout)
	defer cancel()
	r = r.WithContext(ctx)

	rec := &responseRecorder{ResponseWriter: w, status: http.StatusOK}

	_, err := b.breaker.Execute(ctx, func() (*http.Response, error) {
		b.proxy.ServeHTTP(rec, r)
		if rec.status >= 500 {
			return nil, fmt.Errorf("backend %s returned %d", b.Name, rec.status)
		}
		return nil, nil
	})

	if err != nil && errIsBreakerOpen(err) && !rec.wrote {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"` + b.Name + ` is temporarily unavailable (circuit open)"}`))
	}
}

func errIsBreakerOpen(err error) bool {
	return err == gobreaker.ErrOpenState || err == gobreaker.ErrTooManyRequests
}

type responseRecorder struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (r *responseRecorder) WriteHeader(status int) {
	r.status = status
	r.wrote = true
	r.ResponseWriter.WriteHeader(status)
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	r.wrote = true
	return r.ResponseWriter.Write(b)
}
