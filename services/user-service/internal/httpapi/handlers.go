package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/logging"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/rediscache"
	"github.com/alirezawaskari/distributed-commerce-platform/services/user-service/internal/domain"
	"github.com/alirezawaskari/distributed-commerce-platform/services/user-service/internal/events"
	"github.com/alirezawaskari/distributed-commerce-platform/services/user-service/internal/repository"
)

const userCacheTTL = 60 * time.Second

type Handlers struct {
	repo      *repository.UserRepository
	publisher *events.Publisher
	cache     *rediscache.Cache
	logger    *slog.Logger
}

func NewHandlers(repo *repository.UserRepository, publisher *events.Publisher, cache *rediscache.Cache, logger *slog.Logger) *Handlers {
	return &Handlers{repo: repo, publisher: publisher, cache: cache, logger: logger}
}

func (h *Handlers) Routes(r chi.Router) {
	r.Post("/users", h.createUser)
	r.Get("/users/{id}", h.getUser)
	r.Get("/users", h.listUsers)
}

func (h *Handlers) createUser(w http.ResponseWriter, r *http.Request) {
	var in domain.CreateUserInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if in.Email == "" || in.FullName == "" {
		writeError(w, http.StatusBadRequest, "email and full_name are required")
		return
	}

	ctx := r.Context()
	log := logging.FromContext(ctx, h.logger)

	u, err := h.repo.Create(ctx, in)
	if errors.Is(err, repository.ErrDuplicateEmail) {
		writeError(w, http.StatusConflict, "email already registered")
		return
	}
	if err != nil {
		log.Error("create user failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to create user")
		return
	}

	// The user row is committed before we attempt to publish. If the broker
	// is unreachable the publish below fails and is logged, but the write
	// already succeeded -- this is the eventual-consistency trade-off
	// documented in ADR-0002: user-service does not use a transactional
	// outbox (unlike order-service), so a downed broker at this exact moment
	// can drop the UserCreated event. Order-service's outbox pattern exists
	// specifically because we decided that trade-off was unacceptable there.
	if err := h.publisher.UserCreated(ctx, domain.UserCreatedEvent{UserID: u.ID, Email: u.Email, FullName: u.FullName}); err != nil {
		log.Error("failed to publish user.created", "error", err, "user_id", u.ID)
	}

	writeJSON(w, http.StatusCreated, u)
}

// getUser is cache-aside over Redis: reads try the cache first and fall back
// to Postgres on a miss (or if Redis itself is unreachable -- GetOrLoad
// degrades gracefully rather than failing the request).
func (h *Handlers) getUser(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	u, err := rediscache.GetOrLoad(r.Context(), h.cache, "user:"+id, userCacheTTL, func(ctx context.Context) (domain.User, error) {
		return h.repo.Get(ctx, id)
	})
	if errors.Is(err, repository.ErrNotFound) {
		writeError(w, http.StatusNotFound, "user not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to fetch user")
		return
	}
	writeJSON(w, http.StatusOK, u)
}

func (h *Handlers) listUsers(w http.ResponseWriter, r *http.Request) {
	users, err := h.repo.List(r.Context(), 100)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list users")
		return
	}
	writeJSON(w, http.StatusOK, users)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
