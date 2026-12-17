// Package bootstrap constructs the query service and owns its lifecycle.
package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

// Application runs the HTTP server and releases dependencies on shutdown.
type Application struct {
	server          *http.Server
	logger          *slog.Logger
	shutdownTimeout time.Duration

	// cleanup releases the dependencies constructed by Build. It runs once,
	// only after the HTTP server has drained.
	cleanup     func() error
	cleanupOnce sync.Once
	cleanupErr  error

	// listen is replaceable in tests.
	listen func(network, address string) (net.Listener, error)
}

// Run serves until SIGINT/SIGTERM or a server failure, then shuts down.
func (a *Application) Run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return a.run(ctx)
}

// Close releases dependencies without running the server. It is used when
// startup fails after Build returned.
func (a *Application) Close() error { return a.closeResources() }

func (a *Application) closeResources() error {
	a.cleanupOnce.Do(func() {
		if a.cleanup != nil {
			a.cleanupErr = a.cleanup()
		}
	})
	return a.cleanupErr
}

// run is separate from Run so the lifecycle can be tested without signals.
//
// Shutdown sequence: stop accepting connections, let in-flight requests
// finish within shutdownTimeout, force-close what remains, then release
// dependencies. Dependencies are not closed while handlers may still use
// them (when the graceful shutdown did not complete).
func (a *Application) run(ctx context.Context) error {
	if a.server == nil {
		return errors.New("HTTP server is nil")
	}
	logger := a.logger
	if logger == nil {
		logger = slog.Default()
	}
	listen := a.listen
	if listen == nil {
		listen = net.Listen
	}

	// Bind before serving so that address errors fail startup synchronously.
	listener, err := listen("tcp", a.server.Addr)
	if err != nil {
		return errors.Join(fmt.Errorf("listen on %s: %w", a.server.Addr, err), a.closeResources())
	}

	serverErr := make(chan error, 1)
	go func() {
		logger.Info("query service listening", "address", listener.Addr().String())
		serverErr <- a.server.Serve(listener)
	}()

	var runErr error
	serverReturned := false
	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case err := <-serverErr:
		serverReturned = true
		runErr = unexpectedServerExit(err)
	}

	logger.Info("stopping HTTP server; draining in-flight requests", "timeout", a.shutdownTimeout.String())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), a.shutdownTimeout)
	shutdownErr := a.server.Shutdown(shutdownCtx)
	cancel()

	if shutdownErr != nil {
		logger.Error("graceful shutdown did not complete; closing connections", "error", shutdownErr)
		if closeErr := a.server.Close(); closeErr != nil && !errors.Is(closeErr, http.ErrServerClosed) {
			shutdownErr = errors.Join(shutdownErr, fmt.Errorf("force-close HTTP server: %w", closeErr))
		}
	}

	if !serverReturned {
		runErr = errors.Join(runErr, unexpectedServerExit(<-serverErr))
	}

	if shutdownErr != nil {
		return errors.Join(runErr, fmt.Errorf("HTTP shutdown did not complete safely: %w", shutdownErr))
	}

	logger.Info("HTTP server stopped; releasing resources")
	if cleanupErr := a.closeResources(); cleanupErr != nil {
		logger.Error("resource cleanup failed", "error", cleanupErr)
		runErr = errors.Join(runErr, cleanupErr)
	}
	if runErr != nil {
		return runErr
	}
	logger.Info("query service stopped")
	return nil
}

// unexpectedServerExit converts Serve's return value: ErrServerClosed is
// the normal result of Shutdown; anything else is a failure.
func unexpectedServerExit(err error) error {
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	if err == nil {
		return errors.New("HTTP server stopped unexpectedly")
	}
	return fmt.Errorf("HTTP server failed: %w", err)
}
