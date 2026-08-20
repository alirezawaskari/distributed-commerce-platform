// Package httpmw provides the standard middleware chain applied by every
// HTTP-facing service: correlation-id propagation, request tracing/metrics,
// and panic recovery.
package httpmw

import (
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/logging"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/metrics"
)

const CorrelationIDHeader = "X-Correlation-ID"

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

// CorrelationID reads an inbound correlation id or mints a new one, stashes it
// on the request context and echoes it back on the response so callers can
// correlate logs/traces across every hop of a request.
func CorrelationID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cid := r.Header.Get(CorrelationIDHeader)
		if cid == "" {
			cid = uuid.NewString()
		}
		ctx := logging.WithCorrelationID(r.Context(), cid)
		w.Header().Set(CorrelationIDHeader, cid)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// Metrics records request count and latency per route template.
func Metrics(m *metrics.Metrics, routeLabel func(*http.Request) string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rec, r)
			route := routeLabel(r)
			m.ObserveHTTP(r.Method, route, http.StatusText(rec.status), time.Since(start))
		})
	}
}

// Recover converts panics in handlers into 500s instead of crashing the process.
func Recover(logger interface {
	Error(msg string, args ...any)
}) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				if err := recover(); err != nil {
					logger.Error("panic recovered", "error", err, "path", r.URL.Path)
					w.WriteHeader(http.StatusInternalServerError)
				}
			}()
			next.ServeHTTP(w, r)
		})
	}
}
