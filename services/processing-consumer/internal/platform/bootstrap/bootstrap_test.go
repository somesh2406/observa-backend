package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/observa-platform/observa/services/processing-consumer/internal/config"
)

func dur(v time.Duration) config.Duration { return config.Duration(v) }

func budgetConfig() config.Config {
	var c config.Config
	c.Consumer.MaxAttempts = 3
	c.Consumer.RetryInitialBackoff = dur(time.Second)
	c.Consumer.RetryMaxBackoff = dur(4 * time.Second)
	c.Consumer.AttemptTimeout = dur(10 * time.Second) // unit budget: 53s
	c.Consumer.RebalanceTimeout = dur(time.Minute)
	c.HTTP.ShutdownTimeout = dur(time.Minute)
	return c
}

func TestValidateProcessingBudget(t *testing.T) {
	if err := validateProcessingBudget(budgetConfig()); err != nil {
		t.Fatalf("valid budget rejected: %v", err)
	}

	c := budgetConfig()
	c.Consumer.RebalanceTimeout = dur(52 * time.Second)
	if err := validateProcessingBudget(c); err == nil || !strings.Contains(err.Error(), "consumer.rebalance_timeout") {
		t.Fatalf("expected rebalance budget error, got %v", err)
	}

	c = budgetConfig()
	c.HTTP.ShutdownTimeout = dur(30 * time.Second)
	if err := validateProcessingBudget(c); err == nil || !strings.Contains(err.Error(), "http.shutdown_timeout") {
		t.Fatalf("expected shutdown budget error, got %v", err)
	}
}

const buildConfigTemplate = `{
  "service": "processing-consumer",
  "environment": "development",
  "http": {"address": "127.0.0.1:0", "read_header_timeout": "5s", "shutdown_timeout": "2m"},
  "kafka": {"brokers": ["127.0.0.1:1"], "sasl_mechanism": "SCRAM-SHA-512"},
  "vault": {
    "enabled": true, "address": %q, "kv_v2_path": "kafka/processing",
    "token_env": "OBSERVA_TEST_VAULT_TOKEN", "request_timeout": "2s",
    "username_secret_key": "username", "password_secret_key": "password"
  },
  "iceberg": {},
  "clickhouse": {},
  "consumer": {
    "group_id": "g", "topics": ["observa.events.v1"], "client_id": "c",
    "min_fetch_bytes": 1, "max_fetch_bytes": 1048576, "max_fetch_partition_bytes": 1048576,
    "max_concurrent_fetches": 1, "session_timeout": "45s", "heartbeat_interval": "3s",
    "rebalance_timeout": %q, "fetch_max_wait": "500ms", "start_offset": "earliest",
    "dry_run": true, "max_attempts": 3, "retry_initial_backoff": "1s", "retry_max_backoff": "4s",
    "attempt_timeout": "10s"
  },
  "logger": {"level": "error"}
}`

// Startup must reject an impossible timeout budget before it resolves
// credentials or opens any network connection.
func TestBuildValidatesBudgetBeforeAnyNetworkCall(t *testing.T) {
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "OBSERVA_PROCESSING_") || strings.HasPrefix(entry, "OBSERVA_ENVIRONMENT=") {
			t.Skip("OBSERVA_* environment variables would override the test file")
		}
	}
	t.Setenv("OBSERVA_TEST_VAULT_TOKEN", "test-token")

	var vaultRequests atomic.Int32
	vault := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		vaultRequests.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer vault.Close()

	write := func(rebalance string) string {
		path := filepath.Join(t.TempDir(), "config.json")
		if err := os.WriteFile(path, []byte(fmt.Sprintf(buildConfigTemplate, vault.URL, rebalance)), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	_, err := BuildContext(context.Background(), write("30s"))
	if err == nil || !strings.Contains(err.Error(), "consumer.rebalance_timeout") {
		t.Fatalf("expected budget rejection, got %v", err)
	}
	if n := vaultRequests.Load(); n != 0 {
		t.Fatalf("Vault was contacted %d times before the budget was validated", n)
	}

	// Control: with a valid budget the same build does reach Vault.
	_, err = BuildContext(context.Background(), write("2m"))
	if err == nil || !strings.Contains(err.Error(), "Vault") {
		t.Fatalf("expected the Vault request to fail, got %v", err)
	}
	if vaultRequests.Load() == 0 {
		t.Fatal("control build never reached Vault; the first assertion proves nothing")
	}
}

func TestCleanupStackRunsInReverseOrderOnce(t *testing.T) {
	var order []string
	stack := &cleanupStack{}
	stack.add(func(context.Context) error { order = append(order, "iceberg"); return nil })
	stack.add(func(context.Context) error { order = append(order, "clickhouse"); return errors.New("close failed") })
	stack.add(func(context.Context) error { order = append(order, "dlq"); return nil })

	_, err := rollbackBuild(stack, errors.New("initialize Kafka consumer"))
	if err == nil || !strings.Contains(err.Error(), "initialize Kafka consumer") || !strings.Contains(err.Error(), "close failed") {
		t.Fatalf("rollback error must carry the cause and cleanup failures: %v", err)
	}
	if got := strings.Join(order, ","); got != "dlq,clickhouse,iceberg" {
		t.Fatalf("cleanup order = %s, want reverse construction order", got)
	}

	_ = stack.run(context.Background())
	if len(order) != 3 {
		t.Fatal("cleanup actions ran more than once")
	}
}

// --- Application lifecycle with controllable components.

type lifecycleLog struct {
	mu     sync.Mutex
	events []string
}

func (l *lifecycleLog) add(e string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e)
}

func (l *lifecycleLog) has(e string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, x := range l.events {
		if x == e {
			return true
		}
	}
	return false
}

func (l *lifecycleLog) index(e string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i, x := range l.events {
		if x == e {
			return i
		}
	}
	return -1
}

type fakeRunner struct {
	log        *lifecycleLog
	ignoreStop bool
	runErr     error
	started    chan struct{}
	stop       chan struct{}
	stopOnce   sync.Once
}

func newFakeRunner(log *lifecycleLog) *fakeRunner {
	return &fakeRunner{log: log, started: make(chan struct{}), stop: make(chan struct{})}
}

func (r *fakeRunner) Run(ctx context.Context) error {
	close(r.started)
	if r.runErr != nil {
		return r.runErr
	}
	stop := r.stop
	if r.ignoreStop {
		stop = nil // in-flight work that does not finish before the deadline
	}
	select {
	case <-stop:
		r.log.add("runner drained")
	case <-ctx.Done():
		r.log.add("runner force-cancelled")
	}
	return nil
}

func (r *fakeRunner) Stop() {
	r.log.add("runner stop")
	r.stopOnce.Do(func() { close(r.stop) })
}

func (r *fakeRunner) Close() { r.log.add("runner close") }

type fakeServer struct {
	log    *lifecycleLog
	closed chan struct{}
	once   sync.Once
}

func newFakeServer(log *lifecycleLog) *fakeServer {
	return &fakeServer{log: log, closed: make(chan struct{})}
}

func (s *fakeServer) ListenAndServe() error {
	<-s.closed
	return http.ErrServerClosed
}

func (s *fakeServer) Shutdown(context.Context) error {
	s.log.add("server shutdown")
	s.once.Do(func() { close(s.closed) })
	return nil
}

func (s *fakeServer) Close() error {
	s.log.add("server close")
	s.once.Do(func() { close(s.closed) })
	return nil
}

func newApp(log *lifecycleLog, runner *fakeRunner, timeout time.Duration) *Application {
	return &Application{
		server:          newFakeServer(log),
		runner:          runner,
		logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		shutdownTimeout: timeout,
		cleanup: func(ctx context.Context) error {
			if ctx.Err() != nil {
				log.add("cleanup with expired context")
			}
			log.add("cleanup")
			return nil
		},
	}
}

func TestGracefulShutdownDrainsThenReleasesDependencies(t *testing.T) {
	log := &lifecycleLog{}
	runner := newFakeRunner(log)
	app := newApp(log, runner, 5*time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- app.run(ctx) }()

	<-runner.started
	cancel() // SIGTERM

	if err := <-done; err != nil {
		t.Fatalf("graceful shutdown returned %v", err)
	}

	stop, drained, cleanup := log.index("runner stop"), log.index("runner drained"), log.index("cleanup")
	if stop < 0 || drained < 0 || cleanup < 0 || !(stop < drained && drained < cleanup) {
		t.Fatalf("lifecycle order wrong: %v", log.events)
	}
	if log.has("runner force-cancelled") || log.has("cleanup with expired context") {
		t.Fatalf("graceful shutdown cancelled processing or used an expired context: %v", log.events)
	}
	if !log.has("runner close") {
		t.Fatal("Kafka client was not closed")
	}
}

func TestForcedShutdownCancelsWorkAndSkipsSharedCleanup(t *testing.T) {
	log := &lifecycleLog{}
	runner := newFakeRunner(log)
	runner.ignoreStop = true
	app := newApp(log, runner, 50*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- app.run(ctx) }()

	<-runner.started
	cancel()

	err := <-done
	if err == nil || !strings.Contains(err.Error(), "shutdown exceeded") {
		t.Fatalf("expected shutdown deadline error, got %v", err)
	}
	if !strings.Contains(err.Error(), "dependency cleanup skipped") {
		t.Fatalf("forced shutdown must report skipped cleanup: %v", err)
	}
	if log.has("cleanup") {
		t.Fatal("shared dependencies were closed while processing may still use them")
	}
	if !log.has("runner close") || !log.has("server close") {
		t.Fatalf("forced shutdown must force-close clients: %v", log.events)
	}

	// forceCancel cancels the processing context so in-flight work unwinds.
	deadline := time.After(5 * time.Second)
	for !log.has("runner force-cancelled") {
		select {
		case <-deadline:
			t.Fatal("processing context was never cancelled")
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestConsumerFailureShutsDownAndCleansUp(t *testing.T) {
	log := &lifecycleLog{}
	runner := newFakeRunner(log)
	runner.runErr = errors.New("batch processing exhausted 3 attempts; offsets remain uncommitted")
	app := newApp(log, runner, 5*time.Second)

	err := app.run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "consumer stopped unexpectedly") {
		t.Fatalf("expected the consumer failure to be returned, got %v", err)
	}
	if !log.has("cleanup") || !log.has("server shutdown") {
		t.Fatalf("dependencies were not released after a consumer failure: %v", log.events)
	}
}
