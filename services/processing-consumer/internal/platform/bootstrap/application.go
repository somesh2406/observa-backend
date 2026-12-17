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

type consumerRunner interface {
	Run(context.Context) error
	Stop()
	Close()
}

type healthServer interface {
	ListenAndServe() error
	Shutdown(context.Context) error
	Close() error
}

type Application struct {
	server          healthServer
	runner          consumerRunner
	logger          *slog.Logger
	shutdownTimeout time.Duration

	// cleanup releases dependencies constructed by Build.
	// It must respect the supplied shutdown context.
	cleanup func(context.Context) error

	runOnce sync.Once
	runErr  error

	runnerCloseOnce sync.Once
	serverCloseOnce sync.Once
	cleanupOnce     sync.Once

	serverCloseErr error
	cleanupErr     error
}

func (a *Application) Run() error {
	if a == nil {
		return errors.New("application is nil")
	}

	a.runOnce.Do(func() {
		ctx, stop := signal.NotifyContext(
			context.Background(),
			os.Interrupt,
			syscall.SIGTERM,
		)
		defer stop()

		a.runErr = a.run(ctx)
	})

	return a.runErr
}

// run contains the application lifecycle independently of OS signals.
// Keeping it separate makes lifecycle behavior testable.
func (a *Application) run(parent context.Context) error {
	if parent == nil {
		return errors.New("application context is nil")
	}
	if a.server == nil {
		return errors.New("health server is nil")
	}
	if a.runner == nil {
		return errors.New("consumer runner is nil")
	}

	log := a.logger
	if log == nil {
		log = slog.Default()
	}

	shutdownTimeout := a.shutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultShutdownTimeout
	}

	// Processing must not be cancelled merely because a shutdown signal
	// was received. Runner.Stop() is responsible for stopping new polling.
	runCtx, forceCancel := context.WithCancel(context.Background())
	defer forceCancel()

	serverErrCh := make(chan error, 1)
	runnerErrCh := make(chan error, 1)

	go func() {
		serverErrCh <- a.server.ListenAndServe()
	}()

	go func() {
		runnerErrCh <- a.runner.Run(runCtx)
	}()

	log.Info("processing consumer application started")

	var (
		fatalErr   error
		serverDone bool
		runnerDone bool
	)

	// Wait for a shutdown signal or unexpected component termination.
	select {
	case <-parent.Done():
		log.Info("application shutdown requested")

	case err := <-serverErrCh:
		serverDone = true
		fatalErr = fmt.Errorf(
			"health server stopped unexpectedly: %w",
			unexpectedExitError(err),
		)

	case err := <-runnerErrCh:
		runnerDone = true

		if err != nil {
			fatalErr = fmt.Errorf(
				"consumer stopped unexpectedly: %w",
				err,
			)
		} else if parent.Err() == nil {
			fatalErr = errors.New(
				"consumer stopped without a shutdown request",
			)
		}
	}

	if fatalErr != nil {
		log.Error("application component terminated unexpectedly", "error", fatalErr)
	}

	// One deadline covers the entire shutdown operation.
	shutdownCtx, shutdownCancel := context.WithTimeout(
		context.Background(),
		shutdownTimeout,
	)
	defer shutdownCancel()

	log.Info("application shutdown started", "timeout", shutdownTimeout)

	// Stop new Kafka polling while allowing already-fetched records
	// to finish processing.
	a.runner.Stop()

	// Gracefully stop the health server if it is still running.
	var serverShutdownCh chan error

	if !serverDone {
		serverShutdownCh = make(chan error, 1)

		go func() {
			serverShutdownCh <- a.server.Shutdown(shutdownCtx)
		}()
	}

	runnerCh := runnerErrCh
	serverCh := serverErrCh

	if runnerDone {
		runnerCh = nil
	}
	if serverDone {
		serverCh = nil
	}

	var shutdownErr error

	for runnerCh != nil || serverCh != nil || serverShutdownCh != nil {
		select {
		case err := <-runnerCh:
			runnerDone = true
			runnerCh = nil

			if err != nil {
				shutdownErr = errors.Join(
					shutdownErr,
					fmt.Errorf("consumer shutdown: %w", err),
				)
			}

		case err := <-serverCh:
			serverDone = true
			serverCh = nil

			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				shutdownErr = errors.Join(
					shutdownErr,
					fmt.Errorf("health server termination: %w", err),
				)
			}

		case err := <-serverShutdownCh:
			serverShutdownCh = nil

			if err != nil {
				shutdownErr = errors.Join(
					shutdownErr,
					fmt.Errorf("graceful health server shutdown: %w", err),
				)

				if closeErr := a.forceCloseServer(); closeErr != nil {
					shutdownErr = errors.Join(
						shutdownErr,
						fmt.Errorf("force-close health server: %w", closeErr),
					)
				}
			}

		case <-shutdownCtx.Done():
			return a.forceShutdown(
				log,
				forceCancel,
				shutdownTimeout,
				fatalErr,
				shutdownErr,
				runnerDone,
				serverDone,
			)
		}
	}

	// Do not start cleanup if the deadline expired while the final
	// component completion was being observed.
	if err := shutdownCtx.Err(); err != nil {
		return a.forceShutdown(
			log,
			forceCancel,
			shutdownTimeout,
			fatalErr,
			shutdownErr,
			runnerDone,
			serverDone,
		)
	}

	log.Info("application components stopped; closing dependencies")

	cleanupErr := a.closeResources(shutdownCtx)

	finalErr := errors.Join(
		fatalErr,
		shutdownErr,
		cleanupErr,
	)

	if finalErr != nil {
		log.Error("application shutdown completed with errors", "error", finalErr)
		return finalErr
	}

	log.Info("processing consumer application stopped successfully")

	return nil
}

func unexpectedExitError(err error) error {
	if err == nil {
		return errors.New("server exited without an error")
	}

	return err
}

// forceShutdown cancels unfinished processing and force-closes clients.
//
// Shared dependencies are deliberately not cleaned up here because
// components may still be using them.
func (a *Application) forceShutdown(
	log *slog.Logger,
	forceCancel context.CancelFunc,
	shutdownTimeout time.Duration,
	fatalErr error,
	shutdownErr error,
	runnerDone bool,
	serverDone bool,
) error {
	if log == nil {
		log = slog.Default()
	}

	log.Error("application shutdown deadline exceeded")

	forceCancel()

	a.closeRunner()

	serverCloseErr := a.forceCloseServer()

	timeoutErr := fmt.Errorf(
		"application shutdown exceeded %s",
		shutdownTimeout,
	)

	if !runnerDone || !serverDone {
		timeoutErr = errors.Join(
			timeoutErr,
			errors.New(
				"dependency cleanup skipped because application components may still be active",
			),
		)

		return errors.Join(
			fatalErr,
			shutdownErr,
			timeoutErr,
			serverCloseErr,
		)
	}

	// The deadline has already expired. Do not attempt normal cleanup
	// with an expired context.
	return errors.Join(
		fatalErr,
		shutdownErr,
		timeoutErr,
		serverCloseErr,
	)
}

func (a *Application) closeRunner() {
	a.runnerCloseOnce.Do(func() {
		if a.runner != nil {
			a.runner.Close()
		}
	})
}

func (a *Application) forceCloseServer() error {
	a.serverCloseOnce.Do(func() {
		if a.server != nil {
			a.serverCloseErr = a.server.Close()

			if errors.Is(a.serverCloseErr, http.ErrServerClosed) {
				a.serverCloseErr = nil
			}
		}
	})

	return a.serverCloseErr
}

func (a *Application) closeResources(ctx context.Context) error {
	a.closeRunner()

	a.cleanupOnce.Do(func() {
		if a.cleanup != nil {
			a.cleanupErr = a.cleanup(ctx)
		}
	})

	return a.cleanupErr
}
