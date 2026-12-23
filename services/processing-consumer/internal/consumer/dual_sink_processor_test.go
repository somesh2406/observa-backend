package consumer

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/observa-platform/observa/libs/eventcontract"
	"github.com/observa-platform/observa/services/processing-consumer/internal/clickhousestore"
	"github.com/observa-platform/observa/services/processing-consumer/internal/icebergstore"
	"github.com/observa-platform/observa/services/processing-consumer/internal/testevent"
	"github.com/twmb/franz-go/pkg/kgo"
)

// fakeIceberg records batches and returns scripted errors.
type fakeIceberg struct {
	log     *eventLog
	errs    []error // consumed one per call; nil when exhausted
	batches [][]icebergstore.EventRecord
}

func (f *fakeIceberg) Write(ctx context.Context, r *kgo.Record, e eventcontract.Event) error {
	return f.WriteBatch(ctx, []icebergstore.EventRecord{{Record: r, Event: e}})
}

func (f *fakeIceberg) WriteBatch(_ context.Context, items []icebergstore.EventRecord) error {
	f.batches = append(f.batches, items)
	f.log.add("iceberg:%d", len(items))
	if len(f.errs) > 0 {
		err := f.errs[0]
		f.errs = f.errs[1:]
		return err
	}
	return nil
}

type fakeClickHouse struct {
	log     *eventLog
	errs    []error
	batches [][]icebergstore.EventRecord
}

func (f *fakeClickHouse) WriteBatch(_ context.Context, items []icebergstore.EventRecord) error {
	f.batches = append(f.batches, items)
	f.log.add("clickhouse:%d", len(items))
	if len(f.errs) > 0 {
		err := f.errs[0]
		f.errs = f.errs[1:]
		return err
	}
	return nil
}

func newDualSink(t *testing.T) (*DualSinkProcessor, *fakeIceberg, *fakeClickHouse, *eventLog) {
	t.Helper()
	log := &eventLog{}
	ice := &fakeIceberg{log: log}
	ch := &fakeClickHouse{log: log}
	p, err := NewDualSinkProcessor(ice, ch)
	if err != nil {
		t.Fatal(err)
	}
	return p, ice, ch, log
}

func TestDualSinkWritesIcebergThenClickHouse(t *testing.T) {
	p, ice, ch, log := newDualSink(t)

	if err := p.ProcessBatch(context.Background(), records(0, 1, 2)); err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}

	assertEvents(t, log.snapshot(), "iceberg:2", "clickhouse:2")
	if ice.batches[0][1].Event.ID != "evt-0-2" || ch.batches[0][1].Record.Offset != 2 {
		t.Fatalf("sinks did not receive the decoded batch in order")
	}
}

// H2: a record that is contract-valid but cannot be stored by ClickHouse
// (DateTime64(9) range) must be rejected before either sink writes anything.
func TestDualSinkRejectsClickHouseInvalidRecordBeforeAnyWrite(t *testing.T) {
	cases := map[string]testevent.Options{
		"event time before 1900":    {EventTime: "0001-01-01T00:00:00Z"},
		"event time after 2262":     {EventTime: "3000-01-01T00:00:00Z"},
		"received-at after 2262":    {ReceivedAt: "2300-01-01T00:00:00Z"},
		"received-at before epoch":  {ReceivedAt: "1960-01-01T00:00:00Z"},
		"just above DateTime64 max": {EventTime: "2262-04-11T23:47:16.000000001Z"},
	}

	for name, opts := range cases {
		t.Run(name, func(t *testing.T) {
			p, _, _, log := newDualSink(t)
			batch := []*kgo.Record{
				testevent.Record(0, 1, testevent.Options{EventID: "ok"}),
				testevent.Record(0, 2, opts),
			}

			if err := p.ValidateRecord(context.Background(), batch[1]); !IsPermanent(err) {
				t.Fatalf("ValidateRecord: expected permanent error, got %v", err)
			}
			if err := p.ProcessBatch(context.Background(), batch); !IsPermanent(err) {
				t.Fatalf("ProcessBatch: expected permanent error, got %v", err)
			}
			if events := log.snapshot(); len(events) != 0 {
				t.Fatalf("a sink was written before validation failed: %v", events)
			}
		})
	}
}

func TestDualSinkAcceptsDateTime64Boundaries(t *testing.T) {
	p, _, _, _ := newDualSink(t)

	for _, eventTime := range []string{"1900-01-01T00:00:00Z", "2262-04-11T23:47:16Z"} {
		record := testevent.Record(0, 1, testevent.Options{EventTime: eventTime})
		if err := p.ValidateRecord(context.Background(), record); err != nil {
			t.Fatalf("boundary %s rejected: %v", eventTime, err)
		}
	}
}

func TestDualSinkIcebergFailurePreventsClickHouseWrite(t *testing.T) {
	p, ice, _, log := newDualSink(t)
	ice.errs = []error{errors.New("polaris: 503 service unavailable")}

	err := p.ProcessBatch(context.Background(), records(0, 1))
	if err == nil || IsPermanent(err) || IsFatal(err) {
		t.Fatalf("expected transient error, got %v", err)
	}
	assertEvents(t, log.snapshot(), "iceberg:1")
}

func TestDualSinkErrorClassification(t *testing.T) {
	cases := []struct {
		name          string
		icebergErr    error
		clickhouseErr error
		permanent     bool
		fatal         bool
		wantEvents    []string
	}{
		{
			name:       "iceberg invalid record is permanent",
			icebergErr: fmt.Errorf("%w: missing header", icebergstore.ErrInvalidRecord),
			permanent:  true,
			wantEvents: []string{"iceberg:1"},
		},
		{
			name:       "iceberg invalid evidence is permanent",
			icebergErr: fmt.Errorf("%w: sha mismatch", icebergstore.ErrInvalidEvidenceReference),
			permanent:  true,
			wantEvents: []string{"iceberg:1"},
		},
		{
			name:          "clickhouse outage after iceberg success is transient",
			clickhouseErr: errors.New("dial tcp: connection refused"),
			wantEvents:    []string{"iceberg:1", "clickhouse:1"},
		},
		{
			name:          "clickhouse 503 is transient",
			clickhouseErr: &clickhousestore.HTTPError{StatusCode: 503},
			wantEvents:    []string{"iceberg:1", "clickhouse:1"},
		},
		{
			name:          "clickhouse 400 is fatal, never a record error",
			clickhouseErr: &clickhousestore.HTTPError{StatusCode: 400},
			fatal:         true,
			wantEvents:    []string{"iceberg:1", "clickhouse:1"},
		},
		{
			name:          "clickhouse 401 is fatal",
			clickhouseErr: &clickhousestore.HTTPError{StatusCode: 401},
			fatal:         true,
			wantEvents:    []string{"iceberg:1", "clickhouse:1"},
		},
		{
			name:          "clickhouse normalization error is permanent",
			clickhouseErr: fmt.Errorf("%w: bad value", clickhousestore.ErrInvalidRecord),
			permanent:     true,
			wantEvents:    []string{"iceberg:1", "clickhouse:1"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, ice, ch, log := newDualSink(t)
			ice.errs = []error{tc.icebergErr}
			ch.errs = []error{tc.clickhouseErr}

			err := p.ProcessBatch(context.Background(), records(0, 1))
			if err == nil {
				t.Fatal("expected an error")
			}
			if IsPermanent(err) != tc.permanent || IsFatal(err) != tc.fatal {
				t.Fatalf("permanent=%v fatal=%v, want permanent=%v fatal=%v (%v)",
					IsPermanent(err), IsFatal(err), tc.permanent, tc.fatal, err)
			}
			assertEvents(t, log.snapshot(), tc.wantEvents...)
		})
	}
}

// Scenario C/F at unit level: Iceberg accepts the batch, ClickHouse is down.
// The batch is replayed as a whole (Iceberg must deduplicate) and the offset
// is committed only once both sinks have succeeded. Nothing reaches the DLQ.
func TestRunnerReplaysWholeBatchAfterPartialSinkSuccess(t *testing.T) {
	h := newHarness(t)
	p, ice, ch, _ := newDualSink(t)
	ch.errs = []error{errors.New("connection refused"), errors.New("connection refused")}
	h.runner.processor = p

	if _, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10, 11, 12))); err != nil {
		t.Fatalf("processFetches: %v", err)
	}

	if len(ice.batches) != 3 || len(ch.batches) != 3 {
		t.Fatalf("iceberg writes=%d clickhouse writes=%d, want 3 each", len(ice.batches), len(ch.batches))
	}
	for i, batch := range ice.batches {
		if len(batch) != 3 || batch[0].Record.Offset != 10 || batch[2].Record.Offset != 12 {
			t.Fatalf("replay %d changed batch boundaries: %d records", i, len(batch))
		}
	}
	assertEvents(t, h.log.snapshot(), "commit:0:12")
}

func TestRunnerLeavesOffsetsUncommittedWhenClickHouseStaysDown(t *testing.T) {
	h := newHarness(t)
	p, _, ch, _ := newDualSink(t)
	for i := 0; i < 10; i++ {
		ch.errs = append(ch.errs, &clickhousestore.HTTPError{StatusCode: 503})
	}
	h.runner.processor = p

	_, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10, 11)))
	if err == nil || !strings.Contains(err.Error(), "offsets remain uncommitted") {
		t.Fatalf("expected uncommitted error, got %v", err)
	}
	if events := h.log.snapshot(); len(events) != 0 {
		t.Fatalf("commits or DLQ publications during an outage: %v", events)
	}
}

func TestRunnerStopsOnClickHouse400WithoutDLQ(t *testing.T) {
	h := newHarness(t)
	p, _, ch, _ := newDualSink(t)
	ch.errs = []error{&clickhousestore.HTTPError{StatusCode: 400}}
	h.runner.processor = p

	_, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10, 11)))
	if !IsFatal(err) {
		t.Fatalf("expected fatal error, got %v", err)
	}
	if events := h.log.snapshot(); len(events) != 0 {
		t.Fatalf("an ambiguous ClickHouse 400 caused commits or DLQ publications: %v", events)
	}
}

func TestRunnerRoutesClickHouseInvalidRecordToDLQBeforeAnySinkWrite(t *testing.T) {
	h := newHarness(t)
	p, ice, ch, _ := newDualSink(t)
	h.runner.processor = p

	batch := []*kgo.Record{
		testevent.Record(0, 10, testevent.Options{EventID: "a"}),
		testevent.Record(0, 11, testevent.Options{EventID: "b", EventTime: "0001-01-01T00:00:00Z"}),
		testevent.Record(0, 12, testevent.Options{EventID: "c"}),
	}

	if _, err := h.runner.processFetches(context.Background(), testevent.Fetches(batch)); err != nil {
		t.Fatalf("processFetches: %v", err)
	}

	assertEvents(t, h.log.snapshot(), "commit:0:10", "dlq:11", "commit:0:11", "commit:0:12")
	for _, sink := range [][][]icebergstore.EventRecord{ice.batches, ch.batches} {
		for _, b := range sink {
			for _, item := range b {
				if item.Record.Offset == 11 {
					t.Fatal("the invalid record reached a sink")
				}
			}
		}
	}
}
