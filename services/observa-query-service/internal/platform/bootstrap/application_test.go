package bootstrap

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// testApp builds an Application on an ephemeral port and reports the
// bound address.
func testApp(t *testing.T, h http.Handler, shutdown time.Duration, cleanup func() error) (*Application, <-chan string) {
	t.Helper()
	addr := make(chan string, 1)
	app := &Application{
		server:          &http.Server{Addr: "127.0.0.1:0", Handler: h, ReadHeaderTimeout: time.Second},
		logger:          quiet(),
		shutdownTimeout: shutdown,
		cleanup:         cleanup,
		listen: func(network, address string) (net.Listener, error) {
			l, err := net.Listen(network, address)
			if err == nil {
				addr <- l.Addr().String()
			}
			return l, err
		},
	}
	return app, addr
}

func TestGracefulShutdownDrainsThenCleansUpOnce(t *testing.T) {
	inFlight := make(chan struct{})
	finish := make(chan struct{})
	var cleanups atomic.Int32
	var handlerDone atomic.Bool

	app, addr := testApp(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(inFlight)
		<-finish
		handlerDone.Store(true)
		w.WriteHeader(http.StatusOK)
	}), 5*time.Second, func() error {
		if !handlerDone.Load() {
			t.Error("dependencies closed while a request was in flight")
		}
		cleanups.Add(1)
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- app.run(ctx) }()

	responded := make(chan int, 1)
	go func() {
		resp, err := http.Get("http://" + <-addr + "/")
		if err != nil {
			responded <- 0
			return
		}
		resp.Body.Close()
		responded <- resp.StatusCode
	}()

	<-inFlight
	cancel() // SIGTERM equivalent
	time.Sleep(50 * time.Millisecond)
	close(finish)

	if code := <-responded; code != http.StatusOK {
		t.Errorf("in-flight request was not completed: status %d", code)
	}
	if err := <-runErr; err != nil {
		t.Fatalf("run: %v", err)
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	if n := cleanups.Load(); n != 1 {
		t.Errorf("cleanup ran %d times, want 1", n)
	}
}

func TestShutdownTimeoutDoesNotCloseDependencies(t *testing.T) {
	inFlight := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	var cleaned atomic.Bool

	app, addr := testApp(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(inFlight)
		<-release
	}), 50*time.Millisecond, func() error { cleaned.Store(true); return nil })

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- app.run(ctx) }()
	go func() {
		if resp, err := http.Get("http://" + <-addr + "/"); err == nil {
			resp.Body.Close()
		}
	}()

	<-inFlight
	cancel()
	err := <-runErr
	if err == nil {
		t.Fatal("an incomplete shutdown must be reported")
	}
	if cleaned.Load() {
		t.Error("dependencies must not be closed while handlers may still run")
	}
}

func TestListenFailureReleasesResources(t *testing.T) {
	var cleaned atomic.Bool
	app := &Application{
		server:          &http.Server{Addr: "127.0.0.1:0"},
		logger:          quiet(),
		shutdownTimeout: time.Second,
		cleanup:         func() error { cleaned.Store(true); return errors.New("close failed") },
		listen: func(string, string) (net.Listener, error) {
			return nil, errors.New("address in use")
		},
	}
	err := app.run(context.Background())
	if err == nil || !cleaned.Load() {
		t.Fatalf("err = %v, cleaned = %v", err, cleaned.Load())
	}
	if !containsAll(err.Error(), "address in use", "close failed") {
		t.Errorf("both failures must be reported: %v", err)
	}
}

func TestCleanupErrorIsReturned(t *testing.T) {
	app, _ := testApp(t, http.NotFoundHandler(), time.Second, func() error { return errors.New("close ClickHouse client") })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := app.run(ctx); err == nil || !containsAll(err.Error(), "close ClickHouse client") {
		t.Fatalf("err = %v", err)
	}
}

func TestNilServer(t *testing.T) {
	if err := (&Application{}).run(context.Background()); err == nil {
		t.Fatal("expected error")
	}
}

func containsAll(s string, parts ...string) bool {
	for _, p := range parts {
		if !strings.Contains(s, p) {
			return false
		}
	}
	return true
}
