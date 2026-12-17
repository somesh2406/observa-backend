package logger

import (
	"log/slog"
	"os"
	"strings"

	"github.com/observa-platform/observa/services/processing-consumer/internal/config"
)

func New(cfg config.LoggerConfig, serviceName string) *slog.Logger {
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
	if strings.EqualFold(cfg.Format, "text") {
		handler = slog.NewTextHandler(os.Stdout, opts)
	} else {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	}
	if strings.TrimSpace(serviceName) == "" {
		serviceName = "observa-processing-consumer"
	}
	return slog.New(handler).With("service", serviceName)
}
