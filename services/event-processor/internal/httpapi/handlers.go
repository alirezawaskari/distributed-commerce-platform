package httpapi

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Handlers struct {
	pool *pgxpool.Pool
}

func NewHandlers(pool *pgxpool.Pool) *Handlers {
	return &Handlers{pool: pool}
}

func (h *Handlers) Routes(r chi.Router) {
	r.Get("/journeys/{orderID}", h.getJourney)
	r.Get("/journeys", h.listJourneys)
}

// getJourney exposes the CQRS read model built from the event stream --
// useful for demonstrating eventual consistency: right after order creation
// this may 404 for a moment before the projection catches up.
func (h *Handlers) getJourney(w http.ResponseWriter, r *http.Request) {
	orderID := chi.URLParam(r, "orderID")
	row := h.pool.QueryRow(r.Context(), `SELECT order_id, user_id, total_amount, saga_state, last_event, updated_at
		FROM order_journey WHERE order_id = $1`, orderID)

	var j journey
	if err := row.Scan(&j.OrderID, &j.UserID, &j.Total, &j.SagaState, &j.LastEvent, &j.UpdatedAt); err != nil {
		writeError(w, http.StatusNotFound, "journey not found (event may not have arrived yet)")
		return
	}
	writeJSON(w, http.StatusOK, j)
}

func (h *Handlers) listJourneys(w http.ResponseWriter, r *http.Request) {
	rows, err := h.pool.Query(r.Context(), `SELECT order_id, user_id, total_amount, saga_state, last_event, updated_at
		FROM order_journey ORDER BY updated_at DESC LIMIT 100`)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list journeys")
		return
	}
	defer rows.Close()

	var out []journey
	for rows.Next() {
		var j journey
		if err := rows.Scan(&j.OrderID, &j.UserID, &j.Total, &j.SagaState, &j.LastEvent, &j.UpdatedAt); err != nil {
			continue
		}
		out = append(out, j)
	}
	writeJSON(w, http.StatusOK, out)
}

type journey struct {
	OrderID   string  `json:"order_id"`
	UserID    string  `json:"user_id"`
	Total     float64 `json:"total_amount"`
	SagaState string  `json:"saga_state"`
	LastEvent string  `json:"last_event"`
	UpdatedAt any     `json:"updated_at"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
