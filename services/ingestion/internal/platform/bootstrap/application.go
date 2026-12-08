package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

const defaultShutdownTimeout = 30 * time.Second

type Application struct {
	server          *http.Server
	logger          *slog.Logger
	shutdownTimeout time.Duration
	cleanup         func() error
	cleanupOnce     sync.Once
	cleanupErr      error
}

// closeResources executes application cleanup at most once.
// The returned error is preserved for subsequent callers.
func (a *Application) closeResources() error {
	a.cleanupOnce.Do(func() {
		if a.cleanup != nil {
			a.cleanupErr = a.cleanup()
		}
	})

	return a.cleanupErr
}

// Run starts the HTTP server and manages its lifecycle.
func (a *Application) Run() error {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	return a.run(ctx)
}

// run is separated from Run so lifecycle behavior can be tested
// without sending actual operating system signals.
func (a *Application) run(ctx context.Context) error {
	if a.server == nil {
		return errors.New("HTTP server is nil")
	}

	if ctx == nil {
		return errors.New("application context is nil")
	}

	logger := a.logger
	if logger == nil {
		logger = slog.Default()
	}

	shutdownTimeout := a.shutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultShutdownTimeout
	}

	serverErr := make(chan error, 1)

	go func() {
		logger.Info(
			"ingestion service starting",
			"address", a.server.Addr,
		)

		serverErr <- a.server.ListenAndServe()
	}()

	var (
		runErr            error
		serverErrReceived bool
	)

	// Wait for either an OS shutdown signal or an HTTP server failure.
	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")

	case err := <-serverErr:
		serverErrReceived = true

		if err == nil {
			runErr = errors.New(
				"HTTP server stopped unexpectedly",
			)
		} else if !errors.Is(err, http.ErrServerClosed) {
			runErr = fmt.Errorf(
				"HTTP server failed: %w",
				err,
			)
		}
	}

	logger.Info(
		"stopping HTTP server; draining active requests",
	)

	// Use a fresh context because the parent context is already
	// cancelled when shutdown is triggered by an OS signal.
	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		shutdownTimeout,
	)

	shutdownErr := a.server.Shutdown(shutdownCtx)
	cancel()

	if shutdownErr != nil {
		logger.Error(
			"graceful HTTP shutdown failed; forcing connection close",
			"error", shutdownErr,
		)

		if closeErr := a.server.Close(); closeErr != nil &&
			!errors.Is(closeErr, http.ErrServerClosed) {
			shutdownErr = errors.Join(
				shutdownErr,
				fmt.Errorf(
					"force-close HTTP server: %w",
					closeErr,
				),
			)
		}
	}

	// Shutdown or Close causes ListenAndServe to return.
	// Collect its result if the select chose the signal branch.
	if !serverErrReceived {
		err := <-serverErr

		if err == nil {
			runErr = errors.Join(
				runErr,
				errors.New(
					"HTTP server stopped unexpectedly",
				),
			)
		} else if !errors.Is(err, http.ErrServerClosed) {
			runErr = errors.Join(
				runErr,
				fmt.Errorf(
					"HTTP server failed: %w",
					err,
				),
			)
		}
	}

	// If graceful shutdown failed, handlers may still be executing.
	// Do not close dependencies underneath those handlers.
	if shutdownErr != nil {
		return errors.Join(
			runErr,
			fmt.Errorf(
				"HTTP shutdown did not complete safely: %w",
				shutdownErr,
			),
		)
	}

	logger.Info(
		"HTTP server stopped; closing application resources",
	)

	cleanupErr := a.closeResources()

	if cleanupErr != nil {
		logger.Error(
			"application resource cleanup failed",
			"error", cleanupErr,
		)
	}

	finalErr := errors.Join(
		runErr,
		cleanupErr,
	)

	if finalErr != nil {
		return finalErr
	}

	logger.Info("ingestion service stopped")

	return nil
}
