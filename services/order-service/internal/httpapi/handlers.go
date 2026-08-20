package httpapi

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/logging"
	"github.com/alirezawaskari/distributed-commerce-platform/services/order-service/internal/domain"
	"github.com/alirezawaskari/distributed-commerce-platform/services/order-service/internal/grpcclient"
	"github.com/alirezawaskari/distributed-commerce-platform/services/order-service/internal/repository"
)

type Handlers struct {
	repo       *repository.OrderRepository
	userClient *grpcclient.UserClient
	logger     *slog.Logger
}

func NewHandlers(repo *repository.OrderRepository, userClient *grpcclient.UserClient, logger *slog.Logger) *Handlers {
	return &Handlers{repo: repo, userClient: userClient, logger: logger}
}

func (h *Handlers) Routes(r chi.Router) {
	r.Post("/orders", h.createOrder)
	r.Get("/orders/{id}", h.getOrder)
}

func (h *Handlers) createOrder(w http.ResponseWriter, r *http.Request) {
	var in domain.CreateOrderInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if in.UserID == "" || len(in.Items) == 0 {
		writeError(w, http.StatusBadRequest, "user_id and at least one item are required")
		return
	}
	in.IdempotencyKey = r.Header.Get("Idempotency-Key")

	ctx := r.Context()
	log := logging.FromContext(ctx, h.logger)

	// Idempotent create: a client retrying a timed-out POST with the same
	// Idempotency-Key gets the original order rather than a duplicate.
	if existing, found, err := h.repo.FindByIdempotencyKey(ctx, in.IdempotencyKey); err == nil && found {
		writeJSON(w, http.StatusOK, existing)
		return
	}

	if _, err := h.userClient.GetUser(ctx, in.UserID); err != nil {
		switch {
		case errors.Is(err, grpcclient.ErrUserNotFound):
			writeError(w, http.StatusUnprocessableEntity, "user not found or inactive")
		case errors.Is(err, grpcclient.ErrUserUnavailable):
			log.Error("user validation unavailable", "error", err)
			writeError(w, http.StatusServiceUnavailable, "user validation temporarily unavailable, please retry")
		default:
			log.Error("user validation failed", "error", err)
			writeError(w, http.StatusServiceUnavailable, "user validation temporarily unavailable, please retry")
		}
		return
	}

	order, err := h.repo.CreateWithOutbox(ctx, in, domain.OrderCreatedEvent{UserID: in.UserID})
	if err != nil {
		log.Error("create order failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to create order")
		return
	}

	writeJSON(w, http.StatusCreated, order)
}

func (h *Handlers) getOrder(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	order, err := h.repo.Get(r.Context(), id)
	if errors.Is(err, repository.ErrNotFound) {
		writeError(w, http.StatusNotFound, "order not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to fetch order")
		return
	}
	writeJSON(w, http.StatusOK, order)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
