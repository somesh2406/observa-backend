package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/observa-platform/observa/services/processing-consumer/internal/platform/bootstrap"
)

const configEnvironmentVariable = "OBSERVA_PROCESSING_CONSUMER_CONFIG"

func main() {
	if err := run(os.Args[1:]); err != nil {
		slog.Error("processing consumer terminated", "error", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flagSet := flag.NewFlagSet("processing-consumer", flag.ContinueOnError)

	configPath := flagSet.String(
		"config",
		"",
		"Path to the configuration file",
	)

	if err := flagSet.Parse(args); err != nil {
		return fmt.Errorf("parse command-line arguments: %w", err)
	}

	if flagSet.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", flagSet.Args())
	}

	path := strings.TrimSpace(*configPath)

	if path == "" {
		path = strings.TrimSpace(os.Getenv(configEnvironmentVariable))
	}

	if path == "" {
		return fmt.Errorf(
			"configuration path is required: provide -config or set %s",
			configEnvironmentVariable,
		)
	}

	app, err := bootstrap.Build(path)
	if err != nil {
		return fmt.Errorf("build processing consumer application: %w", err)
	}

	if err := app.Run(); err != nil {
		return fmt.Errorf("run processing consumer application: %w", err)
	}

	return nil
}
