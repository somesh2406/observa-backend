// Package logger builds the structured slog logger used across the service.
package logger

import (
	"io"
	"log/slog"
	"os"
	"strings"

	"github.com/observa-platform/observa/services/observa-query-service/internal/config"
)

// New returns a JSON (or text) logger that tags every record with the
// service name and environment, matching the other Observa services.
func New(cfg config.LoggerConfig, serviceName, environment string) *slog.Logger {
	return newWithWriter(os.Stdout, cfg, serviceName, environment)
}

func newWithWriter(w io.Writer, cfg config.LoggerConfig, serviceName, environment string) *slog.Logger {
	var level slog.Level
	switch strings.ToUpper(strings.TrimSpace(cfg.Level)) {
	case "DEBUG":
		level = slog.LevelDebug
	case "WARN":
		level = slog.LevelWarn
	case "ERROR":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{Level: level, AddSource: cfg.AddSource}

	var handler slog.Handler
	if strings.EqualFold(strings.TrimSpace(cfg.Format), "text") {
		handler = slog.NewTextHandler(w, opts)
	} else {
		handler = slog.NewJSONHandler(w, opts)
	}

	if strings.TrimSpace(serviceName) == "" {
		serviceName = "observa-query-service"
	}

	return slog.New(handler).With("service", serviceName, "environment", environment)
}
