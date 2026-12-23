// Command observa-query-service serves the Observa actor and session query
// APIs over the ClickHouse normalized event table.
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/observa-platform/observa/services/observa-query-service/internal/platform/bootstrap"
)

const configEnvironmentVariable = "OBSERVA_QUERY_SERVICE_CONFIG"

func main() {
	if err := run(os.Args[1:]); err != nil {
		slog.Error("observa query service terminated", "error", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("observa-query-service", flag.ContinueOnError)
	configPath := flags.String("config", "", "Path to the configuration file (or set "+configEnvironmentVariable+")")
	if err := flags.Parse(args); err != nil {
		return fmt.Errorf("parse command-line arguments: %w", err)
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", flags.Args())
	}

	path := strings.TrimSpace(*configPath)
	if path == "" {
		path = strings.TrimSpace(os.Getenv(configEnvironmentVariable))
	}
	if path == "" {
		return fmt.Errorf("configuration path is required: provide -config or set %s", configEnvironmentVariable)
	}

	app, err := bootstrap.Build(path)
	if err != nil {
		return fmt.Errorf("build query service: %w", err)
	}
	if err := app.Run(); err != nil {
		return fmt.Errorf("run query service: %w", err)
	}
	return nil
}
