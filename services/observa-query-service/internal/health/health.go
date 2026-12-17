// Package health serves the liveness and readiness probes.
package health

import (
	"context"
	"net/http"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/handler"
)

// readinessTimeout bounds the ClickHouse probe so a slow dependency cannot
// stall the orchestrator's health checks.
const readinessTimeout = 2 * time.Second

// Checker reports whether a required dependency is usable.
type Checker interface {
	Ready(context.Context) error
}

// Register adds GET /health/live and GET /health/ready to mux.
//
// Liveness never touches ClickHouse: a dependency outage must not cause
// the process to be restarted. Readiness verifies that the event table is
// reachable and readable.
func Register(mux *http.ServeMux, checker Checker) {
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) {
		handler.WriteJSON(w, http.StatusOK, map[string]string{"status": "live"})
	})
	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), readinessTimeout)
		defer cancel()
		if checker == nil || checker.Ready(ctx) != nil {
			handler.WriteJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready"})
			return
		}
		handler.WriteJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
}
