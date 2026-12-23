package consumer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/observa-platform/observa/services/processing-consumer/internal/testevent"
	"github.com/twmb/franz-go/pkg/kgo"
)

// eventLog records externally visible actions in order.
type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, fmt.Sprintf(format, args...))
}

func (l *eventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

func (l *eventLog) count(prefix string) int {
	n := 0
	for _, e := range l.snapshot() {
		if strings.HasPrefix(e, prefix) {
			n++
		}
	}
	return n
}

// scriptedProcessor is a durable batch processor whose results are scripted.
type scriptedProcessor struct {
	log      *eventLog
	validate func(*kgo.Record) error
	batch    func(context.Context, []*kgo.Record) error
	single   func(context.Context, *kgo.Record) error
}

func (p *scriptedProcessor) Durable() bool { return true }

func (p *scriptedProcessor) ValidateRecord(_ context.Context, r *kgo.Record) error {
	if p.validate == nil {
		return nil
	}
	return p.validate(r)
}

func (p *scriptedProcessor) ProcessBatch(ctx context.Context, rs []*kgo.Record) error {
	p.log.add("batch:%d-%d", rs[0].Offset, rs[len(rs)-1].Offset)
	if p.batch == nil {
		return nil
	}
	return p.batch(ctx, rs)
}

func (p *scriptedProcessor) Process(ctx context.Context, r *kgo.Record) error {
	p.log.add("single:%d", r.Offset)
	if p.single == nil {
		return nil
	}
	return p.single(ctx, r)
}

type recordingDLQ struct {
	log      *eventLog
	err      error
	failures []Failure
}

func (d *recordingDLQ) Publish(_ context.Context, r *kgo.Record, f Failure) error {
	if d.err != nil {
		d.log.add("dlq-failed:%d", r.Offset)
		return d.err
	}
	d.log.add("dlq:%d", r.Offset)
	d.failures = append(d.failures, f)
	return nil
}

type fatalTestError struct{}

func (fatalTestError) Error() string { return "credentials rejected" }
func (fatalTestError) Fatal() bool   { return true }

type harness struct {
	runner  *Runner
	log     *eventLog
	proc    *scriptedProcessor
	dlq     *recordingDLQ
	rewinds []map[string]map[int32]kgo.EpochOffset
	clock   time.Time
}

func newHarness(t *testing.T) *harness {
	t.Helper()

	h := &harness{log: &eventLog{}, clock: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	h.proc = &scriptedProcessor{log: h.log}
	h.dlq = &recordingDLQ{log: h.log}
	h.runner = &Runner{
		processor:      h.proc,
		deadLetter:     h.dlq,
		logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		maxAttempts:    3,
		initialBackoff: time.Millisecond,
		maxBackoff:     2 * time.Millisecond,
		attemptTimeout: 5 * time.Second,
		commitFn: func(_ context.Context, r *kgo.Record) error {
			h.log.add("commit:%d:%d", r.Partition, r.Offset)
			return nil
		},
		setOffsetsFn: func(m map[string]map[int32]kgo.EpochOffset) {
			h.rewinds = append(h.rewinds, m)
		},
		now: func() time.Time { return h.clock },
	}

	return h
}

func records(partition int32, offsets ...int64) []*kgo.Record {
	out := make([]*kgo.Record, 0, len(offsets))
	for _, offset := range offsets {
		out = append(out, testevent.Record(partition, offset, testevent.Options{
			EventID: fmt.Sprintf("evt-%d-%d", partition, offset),
		}))
	}
	return out
}

func assertEvents(t *testing.T, got []string, want ...string) {
	t.Helper()
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("events:\n got: %v\nwant: %v", got, want)
	}
}

func TestSuccessfulBatchCommitsOnlyAfterProcessing(t *testing.T) {
	h := newHarness(t)

	rewind, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10, 11, 12)))
	if err != nil {
		t.Fatalf("processFetches: %v", err)
	}
	if rewind != nil {
		t.Fatalf("unexpected rewind %v", rewind)
	}

	// One durable batch write, then a single commit of the last offset.
	assertEvents(t, h.log.snapshot(), "batch:10-12", "commit:0:12")
}

// Regression test for C1: a transient sink failure must never fall back to
// per-record processing, route records to the DLQ or commit offsets.
func TestTransientBatchFailureNeverDLQsOrCommits(t *testing.T) {
	h := newHarness(t)
	h.proc.batch = func(context.Context, []*kgo.Record) error { return errors.New("clickhouse: connection refused") }

	_, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10, 11, 12)))
	if err == nil || !strings.Contains(err.Error(), "offsets remain uncommitted") {
		t.Fatalf("expected exhausted-retries error, got %v", err)
	}

	if got := h.log.count("batch:"); got != 3 {
		t.Fatalf("batch attempts = %d, want 3 (max attempts)", got)
	}
	for _, prefix := range []string{"single:", "dlq", "commit:"} {
		if n := h.log.count(prefix); n != 0 {
			t.Fatalf("%q happened %d times after a transient failure: %v", prefix, n, h.log.snapshot())
		}
	}
}

func TestPermanentBatchFailureIsolatesOnlyTheBadRecord(t *testing.T) {
	h := newHarness(t)
	h.proc.batch = func(context.Context, []*kgo.Record) error { return Permanent(errors.New("invalid evidence")) }
	h.proc.single = func(_ context.Context, r *kgo.Record) error {
		if r.Offset == 11 {
			return Permanent(errors.New("invalid evidence"))
		}
		return nil
	}

	if _, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10, 11, 12))); err != nil {
		t.Fatalf("processFetches: %v", err)
	}

	// Permanent errors are not retried; each record is then handled in
	// order and committed only after it is durable or acknowledged by the DLQ.
	assertEvents(t, h.log.snapshot(),
		"batch:10-12",
		"single:10", "commit:0:10",
		"single:11", "dlq:11", "commit:0:11",
		"single:12", "commit:0:12",
	)
	if len(h.dlq.failures) != 1 || h.dlq.failures[0].ErrorType != FailureTypePermanent || h.dlq.failures[0].Attempt != 1 {
		t.Fatalf("unexpected DLQ failure metadata: %+v", h.dlq.failures)
	}
}

func TestTransientFailureDuringIsolationStopsWithoutDLQ(t *testing.T) {
	h := newHarness(t)
	h.proc.batch = func(context.Context, []*kgo.Record) error { return Permanent(errors.New("bad record in batch")) }
	h.proc.single = func(_ context.Context, r *kgo.Record) error {
		if r.Offset == 11 {
			return errors.New("iceberg: service unavailable")
		}
		return nil
	}

	_, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10, 11, 12)))
	if err == nil || !strings.Contains(err.Error(), "offset remains uncommitted") {
		t.Fatalf("expected uncommitted-offset error, got %v", err)
	}

	assertEvents(t, h.log.snapshot(),
		"batch:10-12",
		"single:10", "commit:0:10",
		"single:11", "single:11", "single:11",
	)
}

func TestDLQFailurePreventsSourceCommit(t *testing.T) {
	h := newHarness(t)
	h.proc.validate = func(r *kgo.Record) error {
		if r.Offset == 10 {
			return Permanent(errors.New("contract violation"))
		}
		return nil
	}
	h.proc.single = func(context.Context, *kgo.Record) error { return Permanent(errors.New("contract violation")) }
	h.dlq.err = errors.New("Kafka DLQ publish was not acknowledged: context deadline exceeded")

	_, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10, 11)))
	if err == nil || !strings.Contains(err.Error(), "publish failed record") {
		t.Fatalf("expected DLQ publish error, got %v", err)
	}

	assertEvents(t, h.log.snapshot(), "single:10", "dlq-failed:10")
}

func TestInvalidRecordSplitsBatchAndPreservesOrder(t *testing.T) {
	h := newHarness(t)
	h.proc.validate = func(r *kgo.Record) error {
		if r.Offset == 12 {
			return Permanent(errors.New("contract violation"))
		}
		return nil
	}
	h.proc.single = func(_ context.Context, r *kgo.Record) error {
		if r.Offset == 12 {
			return Permanent(errors.New("contract violation"))
		}
		return nil
	}

	if _, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10, 11, 12, 13, 14))); err != nil {
		t.Fatalf("processFetches: %v", err)
	}

	assertEvents(t, h.log.snapshot(),
		"batch:10-11", "commit:0:11",
		"single:12", "dlq:12", "commit:0:12",
		"batch:13-14", "commit:0:14",
	)
}

func TestFatalErrorStopsImmediatelyWithoutRetryOrDLQ(t *testing.T) {
	h := newHarness(t)
	h.proc.batch = func(context.Context, []*kgo.Record) error {
		return fmt.Errorf("load table: %w", fatalTestError{})
	}

	_, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10, 11), records(1, 20)))
	if !IsFatal(err) {
		t.Fatalf("expected fatal error, got %v", err)
	}

	// No retry, no isolation, no commit, and the next partition is untouched.
	assertEvents(t, h.log.snapshot(), "batch:10-11")
}

func TestEveryAttemptHasItsOwnDeadline(t *testing.T) {
	h := newHarness(t)
	h.runner.attemptTimeout = 20 * time.Millisecond

	var deadlines []time.Duration
	h.proc.batch = func(ctx context.Context, _ []*kgo.Record) error {
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Error("processing attempt has no deadline")
			return errors.New("no deadline")
		}
		deadlines = append(deadlines, time.Until(deadline))
		<-ctx.Done() // a hung sink call is released by the attempt deadline
		return ctx.Err()
	}

	_, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10)))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded after retries, got %v", err)
	}
	if len(deadlines) != 3 {
		t.Fatalf("attempts = %d, want 3", len(deadlines))
	}
	for _, d := range deadlines {
		if d > 20*time.Millisecond {
			t.Fatalf("attempt deadline %s exceeds attempt timeout", d)
		}
	}
	if n := h.log.count("commit:") + h.log.count("dlq"); n != 0 {
		t.Fatalf("timed-out attempts produced commits or DLQ publications: %v", h.log.snapshot())
	}
}

func TestParentCancellationInterruptsBackoff(t *testing.T) {
	h := newHarness(t)
	h.runner.initialBackoff = time.Hour
	h.runner.maxBackoff = time.Hour

	ctx, cancel := context.WithCancel(context.Background())
	h.proc.batch = func(context.Context, []*kgo.Record) error {
		cancel() // forced shutdown while the attempt fails
		return errors.New("transient")
	}

	_, err := h.runner.processFetches(ctx, testevent.Fetches(records(0, 10)))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	assertEvents(t, h.log.snapshot(), "batch:10-10")
}

func TestCommitIsBoundedByDeadline(t *testing.T) {
	h := newHarness(t)
	h.runner.attemptTimeout = 50 * time.Millisecond
	h.runner.commitFn = func(ctx context.Context, r *kgo.Record) error {
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > 50*time.Millisecond {
			t.Errorf("commit context deadline = %v (ok=%v), want <= 50ms", deadline, ok)
		}
		h.log.add("commit:%d:%d", r.Partition, r.Offset)
		return nil
	}

	if _, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10))); err != nil {
		t.Fatalf("processFetches: %v", err)
	}
	assertEvents(t, h.log.snapshot(), "batch:10-10", "commit:0:10")
}

// A commit whose response never arrives must be reported as a failure with
// an unknown outcome, never treated as committed; nothing after it proceeds.
func TestCommitTimeoutIsUncertainAndStopsProcessing(t *testing.T) {
	h := newHarness(t)
	h.runner.attemptTimeout = 20 * time.Millisecond
	h.runner.commitFn = func(ctx context.Context, r *kgo.Record) error {
		h.log.add("commit-attempt:%d:%d", r.Partition, r.Offset)
		<-ctx.Done()
		return ctx.Err()
	}

	_, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10), records(1, 20)))
	if err == nil || !strings.Contains(err.Error(), "broker outcome unknown") {
		t.Fatalf("expected uncertain commit error, got %v", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("commit error should wrap the deadline: %v", err)
	}
	assertEvents(t, h.log.snapshot(), "batch:10-10", "commit-attempt:0:10")
}

func TestCommitFailureStopsLaterPartitions(t *testing.T) {
	h := newHarness(t)
	h.runner.commitFn = func(_ context.Context, r *kgo.Record) error {
		h.log.add("commit-attempt:%d:%d", r.Partition, r.Offset)
		return errors.New("ILLEGAL_GENERATION")
	}

	_, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10), records(1, 20)))
	if err == nil || !strings.Contains(err.Error(), "commit failed") {
		t.Fatalf("expected commit failure, got %v", err)
	}
	assertEvents(t, h.log.snapshot(), "batch:10-10", "commit-attempt:0:10")
}

// The poll budget admits a unit of work only while its worst case still fits
// in the rebalance timeout. Deferred records are rewound, never committed.
func TestPollBudgetDefersRemainingWorkAndRewinds(t *testing.T) {
	h := newHarness(t)
	h.runner.pollBudget = 100 * time.Second
	h.runner.unitBudget = 40 * time.Second
	h.proc.batch = func(context.Context, []*kgo.Record) error {
		h.clock = h.clock.Add(30 * time.Second) // each unit takes 30s
		return nil
	}

	// p0: batches at elapsed 0s and 30s fit (0+40, 30+40 <= 100);
	// the unit at 60s fits exactly (60+40 = 100); p1 at 90s does not.
	p0 := records(0, 1, 2, 3)
	h.proc.validate = func(r *kgo.Record) error {
		if r.Partition == 0 && r.Offset == 2 {
			return Permanent(errors.New("contract violation"))
		}
		return nil
	}
	h.proc.single = func(_ context.Context, r *kgo.Record) error {
		h.clock = h.clock.Add(30 * time.Second)
		return Permanent(errors.New("contract violation"))
	}
	p1 := records(1, 50, 51)
	p1[0].LeaderEpoch = 7

	rewind, err := h.runner.processFetches(context.Background(), testevent.Fetches(p0, p1))
	if err != nil {
		t.Fatalf("processFetches: %v", err)
	}

	assertEvents(t, h.log.snapshot(),
		"batch:1-1", "commit:0:1",
		"single:2", "dlq:2", "commit:0:2",
		"batch:3-3", "commit:0:3",
	)

	want := kgo.EpochOffset{Epoch: 7, Offset: 50}
	if len(rewind) != 1 || len(rewind[testevent.Topic]) != 1 || rewind[testevent.Topic][1] != want {
		t.Fatalf("rewind = %v, want %s[1] -> %v", rewind, testevent.Topic, want)
	}
}

func TestPollBudgetDefersMidPartitionAndLaterPartitions(t *testing.T) {
	h := newHarness(t)
	h.runner.pollBudget = 100 * time.Second
	h.runner.unitBudget = 60 * time.Second
	h.proc.batch = func(context.Context, []*kgo.Record) error { return Permanent(errors.New("bad record")) }
	h.proc.single = func(context.Context, *kgo.Record) error {
		h.clock = h.clock.Add(25 * time.Second)
		return nil
	}

	// Isolation of p0 runs record by record; after two records (50s) the
	// next would need 50+60 > 100s, so 12 and all of p1 are deferred.
	rewind, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10, 11, 12), records(1, 30)))
	if err != nil {
		t.Fatalf("processFetches: %v", err)
	}

	assertEvents(t, h.log.snapshot(),
		"batch:10-12",
		"single:10", "commit:0:10",
		"single:11", "commit:0:11",
	)
	if rewind[testevent.Topic][0].Offset != 12 || rewind[testevent.Topic][1].Offset != 30 {
		t.Fatalf("rewind = %v, want p0@12 and p1@30", rewind)
	}
}

// The first unit of every poll must run even when the unit budget equals
// the rebalance timeout and some time has already elapsed in the poll;
// otherwise every poll would be deferred forever and nothing would progress.
func TestFirstUnitOfEveryPollIsAlwaysAdmitted(t *testing.T) {
	h := newHarness(t)
	h.runner.pollBudget = 40 * time.Second
	h.runner.unitBudget = 40 * time.Second // validateOptions permits equality
	h.proc.validate = func(*kgo.Record) error {
		h.clock = h.clock.Add(time.Millisecond) // decoding/validation takes time
		return nil
	}

	rewind, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10), records(1, 20)))
	if err != nil {
		t.Fatalf("processFetches: %v", err)
	}

	assertEvents(t, h.log.snapshot(), "batch:10-10", "commit:0:10")
	if rewind[testevent.Topic][1].Offset != 20 {
		t.Fatalf("rewind = %v, want p1@20", rewind)
	}
}

func TestStopDefersUnstartedWorkButFinishesInFlightUnit(t *testing.T) {
	h := newHarness(t)
	h.proc.batch = func(context.Context, []*kgo.Record) error {
		h.runner.Stop() // shutdown requested while this unit is in flight
		return nil
	}

	rewind, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10, 11), records(1, 20)))
	if err != nil {
		t.Fatalf("processFetches: %v", err)
	}

	// The in-flight unit completes and commits; the next is not started.
	assertEvents(t, h.log.snapshot(), "batch:10-11", "commit:0:11")
	if rewind[testevent.Topic][1].Offset != 20 {
		t.Fatalf("rewind = %v, want p1@20", rewind)
	}
}

func TestDryRunNeverCommitsOrDLQs(t *testing.T) {
	h := newHarness(t)
	h.runner.dryRun = true
	h.proc.single = func(_ context.Context, r *kgo.Record) error {
		if r.Offset == 11 {
			return Permanent(errors.New("contract violation"))
		}
		return nil
	}

	if _, err := h.runner.processFetches(context.Background(), testevent.Fetches(records(0, 10, 11))); err != nil {
		t.Fatalf("processFetches: %v", err)
	}
	assertEvents(t, h.log.snapshot(), "single:10", "single:11")
}

func TestRetryBudget(t *testing.T) {
	// 3 attempts of 10s, backoffs 1s and 2s, one DLQ publish and one commit.
	got := RetryBudget(3, time.Second, 4*time.Second, 10*time.Second)
	if want := 3*10*time.Second + 3*time.Second + 2*10*time.Second; got != want {
		t.Fatalf("RetryBudget = %s, want %s", got, want)
	}

	// Backoff doubles and is capped at the maximum.
	for attempt, want := range map[int]time.Duration{1: time.Second, 2: 2 * time.Second, 3: 4 * time.Second, 4: 4 * time.Second, 9: 4 * time.Second} {
		if got := backoffDelay(time.Second, 4*time.Second, attempt); got != want {
			t.Fatalf("backoffDelay(attempt %d) = %s, want %s", attempt, got, want)
		}
	}
}

func TestJitterStaysWithinHalfToFullDelay(t *testing.T) {
	for i := 0; i < 1000; i++ {
		if d := jitter(100 * time.Millisecond); d < 50*time.Millisecond || d > 100*time.Millisecond {
			t.Fatalf("jitter = %s, want within [50ms, 100ms]", d)
		}
	}
}

func validOptions() Options {
	return Options{
		Brokers:                []string{"127.0.0.1:1"},
		GroupID:                "group",
		Topics:                 []string{testevent.Topic},
		ClientID:               "client",
		MinFetchBytes:          1,
		MaxFetchBytes:          1 << 20,
		MaxFetchPartitionBytes: 1 << 20,
		MaxConcurrentFetches:   1,
		SessionTimeout:         45 * time.Second,
		HeartbeatInterval:      3 * time.Second,
		RebalanceTimeout:       2 * time.Minute,
		FetchMaxWait:           500 * time.Millisecond,
		StartOffset:            "earliest",
		MaxAttempts:            3,
		RetryInitialBackoff:    time.Second,
		RetryMaxBackoff:        4 * time.Second,
		AttemptTimeout:         10 * time.Second,
	}
}

func TestValidateOptionsRequiresAUnitToFitTheRebalanceTimeout(t *testing.T) {
	if err := validateOptions(validOptions()); err != nil {
		t.Fatalf("valid options rejected: %v", err)
	}

	o := validOptions()
	o.RebalanceTimeout = 52 * time.Second // budget is 53s
	if err := validateOptions(o); err == nil || !strings.Contains(err.Error(), "exceeds the rebalance timeout") {
		t.Fatalf("expected rebalance budget error, got %v", err)
	}

	o = validOptions()
	o.AttemptTimeout = 0
	if err := validateOptions(o); err == nil || !strings.Contains(err.Error(), "attempt timeout") {
		t.Fatalf("expected attempt timeout error, got %v", err)
	}
}

func TestConstructorRefusesUnsafeCommitConfigurations(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	if _, err := NewWithDeadLetterPublisher(validOptions(), ContractValidator{}, &recordingDLQ{log: &eventLog{}}, logger); err == nil ||
		!strings.Contains(err.Error(), "durable processor") {
		t.Fatalf("expected refusal for non-durable processor, got %v", err)
	}

	proc := &scriptedProcessor{log: &eventLog{}}
	if _, err := NewWithDeadLetterPublisher(validOptions(), proc, nil, logger); err == nil ||
		!strings.Contains(err.Error(), "DLQ publisher is required") {
		t.Fatalf("expected refusal without DLQ, got %v", err)
	}
}
