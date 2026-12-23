package health

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

const readinessTimeout = 2 * time.Second

// Dependency represents a component whose readiness is required
// before the application can accept work.
type Dependency interface {
	Ready(context.Context) error
}

type Server struct {
	server     *http.Server
	dependency Dependency
}

func New(
	address string,
	readHeaderTimeout time.Duration,
	dependency Dependency,
) *Server {
	s := &Server{
		dependency: dependency,
	}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /health/live", s.handleLiveness)
	mux.HandleFunc("GET /health/ready", s.handleReadiness)

	s.server = &http.Server{
		Addr:              address,
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
	}

	return s
}

func (s *Server) handleLiveness(
	w http.ResponseWriter,
	_ *http.Request,
) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status": "live",
	})
}

func (s *Server) handleReadiness(
	w http.ResponseWriter,
	r *http.Request,
) {
	if s.dependency == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"status": "not_ready",
		})
		return
	}

	ctx, cancel := context.WithTimeout(
		r.Context(),
		readinessTimeout,
	)
	defer cancel()

	if err := s.dependency.Ready(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"status": "not_ready",
		})
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{
		"status": "ready",
	})
}

// ListenAndServe starts the HTTP health server.
func (s *Server) ListenAndServe() error {
	if s == nil || s.server == nil {
		return errors.New("health server is not initialized")
	}

	return s.server.ListenAndServe()
}

// Shutdown gracefully stops accepting new connections and waits
// for active HTTP handlers to finish.
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil || s.server == nil {
		return nil
	}

	return s.server.Shutdown(ctx)
}

// Close forcefully closes the HTTP server and active connections.
func (s *Server) Close() error {
	if s == nil || s.server == nil {
		return nil
	}

	return s.server.Close()
}

func writeJSON(
	w http.ResponseWriter,
	status int,
	body any,
) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	_ = json.NewEncoder(w).Encode(body)
}
