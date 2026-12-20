package handler

import (
	"log/slog"
	"net/http"

	"github.com/observa-platform/observa/services/observa-query-service/internal/service"
)

// Handler serves the actor, session and dashboard APIs.
type Handler struct {
	actors    *service.ActorService
	sessions  *service.SessionService
	dashboard *service.DashboardService
	logger    *slog.Logger
}

func New(actors *service.ActorService, sessions *service.SessionService, dashboard *service.DashboardService, logger *slog.Logger) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{actors: actors, sessions: sessions, dashboard: dashboard, logger: logger}
}

// Register adds the API routes to mux. scope wraps every API handler and
// must establish the tenant scope (see router.TenantScope).
func (h *Handler) Register(mux *http.ServeMux, scope func(http.Handler) http.Handler) {
	routes := map[string]http.HandlerFunc{
		"GET /api/v1/actors":                           h.listActors,
		"GET /api/v1/actors/{actor_id}":                h.getActor,
		"GET /api/v1/actors/{actor_id}/sessions":       h.listActorSessions,
		"GET /api/v1/actors/{actor_id}/activities":     h.listActorActivities,
		"GET /api/v1/sessions":                         h.listSessions,
		"GET /api/v1/sessions/{session_id}":            h.getSession,
		"GET /api/v1/sessions/{session_id}/activities": h.listSessionActivities,
		"GET /api/v1/dashboard/overview":               h.getDashboardOverview,
	}
	for pattern, fn := range routes {
		mux.Handle(pattern, scope(fn))
	}
}
