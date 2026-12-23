package dlq

import (
	"bytes"
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/observa-platform/observa/services/processing-consumer/internal/consumer"
	"github.com/observa-platform/observa/services/processing-consumer/internal/testevent"
	"github.com/twmb/franz-go/pkg/kgo"
)

func header(r *kgo.Record, key string) string {
	return string(testevent.Header(r, key))
}

func failure() consumer.Failure {
	return consumer.Failure{
		Attempt:   3,
		FailedAt:  time.Date(2026, 12, 1, 10, 0, 0, 5, time.UTC),
		ErrorType: consumer.FailureTypePermanent,
		Err:       errors.New("validate ClickHouse projection: event time out of range"),
	}
}

func TestBuildRecordPreservesSourceAndAddsMetadata(t *testing.T) {
	source := testevent.Record(4, 1234, testevent.Options{Evidence: true})
	source.Headers = append(source.Headers, kgo.RecordHeader{Key: "trace", Value: []byte("a")}, kgo.RecordHeader{Key: "trace", Value: []byte("b")})

	record, err := buildRecord("observa.events.dlq.v1", source, failure())
	if err != nil {
		t.Fatalf("buildRecord: %v", err)
	}

	if record.Topic != "observa.events.dlq.v1" {
		t.Fatalf("topic = %q", record.Topic)
	}
	if !bytes.Equal(record.Key, source.Key) || !bytes.Equal(record.Value, source.Value) || !record.Timestamp.Equal(source.Timestamp) {
		t.Fatal("key, value and timestamp must be preserved exactly")
	}

	// Every original header, including repeated non-Observa ones, survives in order.
	for i, h := range source.Headers {
		if record.Headers[i].Key != h.Key || !bytes.Equal(record.Headers[i].Value, h.Value) {
			t.Fatalf("header %d not preserved", i)
		}
	}

	for key, want := range map[string]string{
		"observa_dlq_original_topic":     testevent.Topic,
		"observa_dlq_original_partition": "4",
		"observa_dlq_original_offset":    "1234",
		"observa_dlq_failed_at":          "2026-12-01T10:00:00.000000005Z",
		"observa_dlq_attempts":           "3",
		"observa_dlq_error_type":         "permanent",
		"observa_dlq_error":              "validate ClickHouse projection: event time out of range",
	} {
		if got := header(record, key); got != want {
			t.Fatalf("%s = %q, want %q", key, got, want)
		}
	}

	// The DLQ record owns copies: later mutation of the source must not leak in.
	source.Value[0] = 'X'
	source.Headers[0].Value[0] = 'X'
	if record.Value[0] == 'X' || record.Headers[0].Value[0] == 'X' {
		t.Fatal("DLQ record shares memory with the source record")
	}
}

func TestBuildRecordBoundsTheErrorHeader(t *testing.T) {
	f := failure()
	f.Err = errors.New(strings.Repeat("e", 10000))

	record, err := buildRecord("dlq", testevent.Record(0, 1, testevent.Options{}), f)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(header(record, "observa_dlq_error")); got != maxDLQErrorBytes {
		t.Fatalf("error header is %d bytes, want %d", got, maxDLQErrorBytes)
	}
}

func TestBuildRecordRejectsIncompleteFailures(t *testing.T) {
	source := testevent.Record(0, 1, testevent.Options{})
	cases := map[string]func(*consumer.Failure){
		"zero attempts":     func(f *consumer.Failure) { f.Attempt = 0 },
		"missing timestamp": func(f *consumer.Failure) { f.FailedAt = time.Time{} },
		"unknown type":      func(f *consumer.Failure) { f.ErrorType = "maybe" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			f := failure()
			mutate(&f)
			if _, err := buildRecord("dlq", source, f); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestOptionsRequireDeliveryTimeout(t *testing.T) {
	o := Options{Brokers: []string{"127.0.0.1:1"}, Topic: "dlq", ClientID: "c"}
	for _, timeout := range []time.Duration{0, 999 * time.Millisecond} {
		o.DeliveryTimeout = timeout
		if err := validateOptions(o); err == nil || !strings.Contains(err.Error(), "at least 1s") {
			t.Fatalf("timeout %s: expected delivery timeout error, got %v", timeout, err)
		}
	}
	o.DeliveryTimeout = time.Second
	if err := validateOptions(o); err != nil {
		t.Fatalf("valid options rejected: %v", err)
	}
}

// unreachableBroker returns an address on which nothing listens.
func unreachableBroker(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func newUnreachablePublisher(t *testing.T, timeout time.Duration) *KafkaPublisher {
	t.Helper()
	p, err := NewKafkaPublisher(Options{
		Brokers:         []string{unreachableBroker(t)},
		Topic:           "observa.events.dlq.v1",
		ClientID:        "test-dlq",
		DeliveryTimeout: timeout,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

// A publication that the broker never acknowledges must fail within the
// delivery timeout and must never be reported as success.
func TestPublishWithoutAcknowledgementFailsWithinDeliveryTimeout(t *testing.T) {
	p := newUnreachablePublisher(t, time.Second)

	start := time.Now()
	err := p.Publish(context.Background(), testevent.Record(0, 1, testevent.Options{}), failure())
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("an unacknowledged publication reported success")
	}
	if !strings.Contains(err.Error(), "not acknowledged") {
		t.Fatalf("unexpected error: %v", err)
	}
	if elapsed > 10*time.Second {
		t.Fatalf("publication blocked for %s despite a 1s delivery timeout", elapsed)
	}
}

func TestPublishHonoursCallerCancellation(t *testing.T) {
	p := newUnreachablePublisher(t, time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := p.Publish(ctx, testevent.Record(0, 1, testevent.Options{}), failure())
	if err == nil {
		t.Fatal("a cancelled publication reported success")
	}
	if time.Since(start) > 10*time.Second {
		t.Fatal("publication ignored caller cancellation")
	}
}

func TestPublishAfterShutdownIsRejected(t *testing.T) {
	p := newUnreachablePublisher(t, time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = p.Shutdown(ctx) // flushing an unreachable broker may report an error

	err := p.Publish(context.Background(), testevent.Record(0, 1, testevent.Options{}), failure())
	if !errors.Is(err, ErrPublisherClosed) {
		t.Fatalf("expected ErrPublisherClosed, got %v", err)
	}
	if err := p.Ready(context.Background()); !errors.Is(err, ErrPublisherClosed) {
		t.Fatalf("closed publisher reported ready: %v", err)
	}
}
