// Package health implements Kubernetes-style liveness/readiness endpoints
// without requiring Kubernetes: docker-compose healthchecks and local curl
// probes hit these same routes.
package health

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
)

// Checker reports whether a dependency is currently reachable.
type Checker func(ctx context.Context) error

type Handler struct {
	mu     sync.RWMutex
	checks map[string]Checker
}

func New() *Handler {
	return &Handler{checks: make(map[string]Checker)}
}

// Register adds a named readiness dependency check (e.g. "postgres", "rabbitmq").
func (h *Handler) Register(name string, c Checker) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.checks[name] = c
}

// Live is the liveness probe: process is up and able to handle HTTP. It never
// checks dependencies -- that's what readiness is for -- so a slow database
// doesn't get the process killed and restarted needlessly.
func (h *Handler) Live(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// Ready is the readiness probe: runs every registered dependency check and
// reports 503 if any fail, so the load balancer / gateway stops routing here.
func (h *Handler) Ready(w http.ResponseWriter, r *http.Request) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	result := map[string]string{}
	ok := true
	for name, check := range h.checks {
		if err := check(r.Context()); err != nil {
			result[name] = err.Error()
			ok = false
		} else {
			result[name] = "ok"
		}
	}

	status := http.StatusOK
	if !ok {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, map[string]any{"status": okString(ok), "checks": result})
}

func okString(ok bool) string {
	if ok {
		return "ready"
	}
	return "not_ready"
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
