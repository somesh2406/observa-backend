// Package router composes the HTTP routes and middleware.
package router

import (
	"log/slog"
	"net/http"
	"net/netip"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/handler"
	"github.com/observa-platform/observa/services/observa-query-service/internal/health"
)

// Config configures the router.
type Config struct {
	Logger         *slog.Logger
	RequestTimeout time.Duration
	TenantHeader   string
	TrustedProxies []netip.Prefix
	// DevelopmentTenant, when set, scopes every API request to this tenant
	// and ignores the tenant header (unauthenticated development mode).
	DevelopmentTenant string
}

// New returns the service's root handler.
//
// Middleware order (outermost first): request ID, panic recovery,
// security headers, request deadline, access log, routing. API routes are
// additionally wrapped in the tenant scope; health probes are not.
func New(cfg Config, api *handler.Handler, ready health.Checker) http.Handler {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	mux := http.NewServeMux()
	health.Register(mux, ready)
	api.Register(mux, TenantScope(cfg.TenantHeader, cfg.TrustedProxies, cfg.DevelopmentTenant, logger))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		handler.WriteError(w, r, http.StatusNotFound, "route_not_found", "No route matches the request")
	})

	var h http.Handler = mux
	h = accessLog(logger, h)
	h = deadline(cfg.RequestTimeout, h)
	h = securityHeaders(cfg.TenantHeader, h)
	h = recoverPanics(logger, h)
	h = requestID(h)
	return h
}
