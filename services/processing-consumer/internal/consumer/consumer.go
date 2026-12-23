package consumer

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

type Options struct {
	Brokers                []string
	GroupID                string
	Topics                 []string
	ClientID               string
	TLS                    bool
	SASLMechanism          string
	Username               string
	Password               string
	MinFetchBytes          int32
	MaxFetchBytes          int32
	MaxFetchPartitionBytes int32
	MaxConcurrentFetches   int
	SessionTimeout         time.Duration
	HeartbeatInterval      time.Duration
	RebalanceTimeout       time.Duration
	FetchMaxWait           time.Duration
	StartOffset            string
	DryRun                 bool
	MaxAttempts            int
	RetryInitialBackoff    time.Duration
	RetryMaxBackoff        time.Duration

	// AttemptTimeout bounds one processing attempt (all sink writes for a
	// batch or record). It is applied independently of graceful shutdown.
	AttemptTimeout time.Duration
}

type Runner struct {
	client     *kgo.Client
	processor  Processor
	deadLetter DeadLetterPublisher
	logger     *slog.Logger

	dryRun         bool
	maxAttempts    int
	initialBackoff time.Duration
	maxBackoff     time.Duration
	attemptTimeout time.Duration

	// unitBudget is the worst-case duration of one unit of work (see
	// RetryBudget). pollBudget is the longest one poll's records may hold
	// the rebalance block: the Kafka rebalance timeout.
	unitBudget time.Duration
	pollBudget time.Duration

	// commitFn is replaceable in tests so acknowledgement behavior
	// can be verified without a live Kafka broker.
	commitFn func(context.Context, *kgo.Record) error

	// setOffsetsFn rewinds consumption for partitions whose polled records
	// were not processed. Replaceable in tests.
	setOffsetsFn func(map[string]map[int32]kgo.EpochOffset)

	// now is replaceable in tests to make poll-budget decisions deterministic.
	now func() time.Time

	// Lifecycle state.
	mu         sync.Mutex
	stopping   bool
	runStarted bool
	pollCancel context.CancelFunc

	closeOnce sync.Once
}

func New(
	o Options,
	processor Processor,
	logger *slog.Logger,
) (*Runner, error) {
	return NewWithDeadLetterPublisher(o, processor, nil, logger)
}

func NewWithDeadLetterPublisher(
	o Options,
	processor Processor,
	deadLetter DeadLetterPublisher,
	logger *slog.Logger,
) (*Runner, error) {
	if processor == nil {
		return nil, errors.New("processor is required")
	}

	if logger == nil {
		return nil, errors.New("logger is required")
	}

	// Offset commits are only safe when successful processing means
	// the event has been durably persisted.
	if !o.DryRun {
		durableProcessor, ok := processor.(DurableProcessor)

		if !ok || !durableProcessor.Durable() {
			return nil, errors.New(
				"refusing to enable offset commits without a durable processor",
			)
		}

		if deadLetter == nil {
			return nil, errors.New(
				"a DLQ publisher is required when offset commits are enabled",
			)
		}
	}

	// Defaults for callers that construct Options directly.
	if o.MaxAttempts < 1 {
		o.MaxAttempts = 3
	}

	if o.RetryInitialBackoff <= 0 {
		o.RetryInitialBackoff = 250 * time.Millisecond
	}

	if o.RetryMaxBackoff <= 0 {
		o.RetryMaxBackoff = max(5*time.Second, o.RetryInitialBackoff)
	}

	if err := validateOptions(o); err != nil {
		return nil, fmt.Errorf("invalid Kafka consumer options: %w", err)
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(o.Brokers...),
		kgo.ConsumerGroup(o.GroupID),
		kgo.ConsumeTopics(o.Topics...),
		kgo.ClientID(o.ClientID),

		// Offsets are committed explicitly after successful processing.
		kgo.DisableAutoCommit(),

		// Hold rebalances while processing records returned by a poll.
		kgo.BlockRebalanceOnPoll(),

		kgo.Balancers(kgo.CooperativeStickyBalancer()),

		kgo.SessionTimeout(o.SessionTimeout),
		kgo.HeartbeatInterval(o.HeartbeatInterval),
		kgo.RebalanceTimeout(o.RebalanceTimeout),
		kgo.FetchMaxWait(o.FetchMaxWait),

		kgo.FetchMinBytes(o.MinFetchBytes),
		kgo.FetchMaxBytes(o.MaxFetchBytes),
		kgo.FetchMaxPartitionBytes(o.MaxFetchPartitionBytes),
		kgo.MaxConcurrentFetches(o.MaxConcurrentFetches),

		kgo.DialTimeout(5 * time.Second),
	}

	if o.TLS {
		opts = append(opts,
			kgo.DialTLSConfig(&tls.Config{
				MinVersion: tls.VersionTLS12,
			}),
		)
	}

	var resetOffset kgo.Offset

	switch o.StartOffset {
	case "earliest":
		resetOffset = kgo.NewOffset().AtStart()

	case "latest":
		resetOffset = kgo.NewOffset().AtEnd()

	default:
		return nil, fmt.Errorf(
			"unsupported start offset %q: expected earliest or latest",
			o.StartOffset,
		)
	}

	opts = append(opts, kgo.ConsumeResetOffset(resetOffset))

	if o.SASLMechanism != "" {
		switch o.SASLMechanism {
		case "PLAIN":
			opts = append(opts,
				kgo.SASL(
					plain.Auth{
						User: o.Username,
						Pass: o.Password,
					}.AsMechanism(),
				),
			)

		case "SCRAM-SHA-256":
			opts = append(opts,
				kgo.SASL(
					scram.Auth{
						User: o.Username,
						Pass: o.Password,
					}.AsSha256Mechanism(),
				),
			)

		case "SCRAM-SHA-512":
			opts = append(opts,
				kgo.SASL(
					scram.Auth{
						User: o.Username,
						Pass: o.Password,
					}.AsSha512Mechanism(),
				),
			)

		default:
			return nil, fmt.Errorf(
				"unsupported Kafka SASL mechanism %q",
				o.SASLMechanism,
			)
		}
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}

	return &Runner{
		client:         client,
		processor:      processor,
		deadLetter:     deadLetter,
		logger:         logger,
		dryRun:         o.DryRun,
		maxAttempts:    o.MaxAttempts,
		initialBackoff: o.RetryInitialBackoff,
		maxBackoff:     o.RetryMaxBackoff,
		attemptTimeout: o.AttemptTimeout,
		unitBudget: RetryBudget(
			o.MaxAttempts,
			o.RetryInitialBackoff,
			o.RetryMaxBackoff,
			o.AttemptTimeout,
		),
		pollBudget: o.RebalanceTimeout,
		commitFn: func(ctx context.Context, record *kgo.Record) error {
			// CommitRecords issues a synchronous commit that franz-go
			// cancels only through ctx; the caller supplies a deadline.
			return client.CommitRecords(ctx, record)
		},
		setOffsetsFn: client.SetOffsets,
		now:          time.Now,
	}, nil
}

func validateOptions(o Options) error {
	if len(o.Brokers) == 0 {
		return errors.New("at least one Kafka broker is required")
	}

	for _, broker := range o.Brokers {
		if strings.TrimSpace(broker) == "" {
			return errors.New("Kafka broker addresses cannot be empty")
		}
	}

	if strings.TrimSpace(o.GroupID) == "" {
		return errors.New("Kafka consumer group ID is required")
	}

	if strings.TrimSpace(o.ClientID) == "" {
		return errors.New("Kafka client ID is required")
	}

	if len(o.Topics) == 0 {
		return errors.New("at least one Kafka topic is required")
	}

	for _, topic := range o.Topics {
		if strings.TrimSpace(topic) == "" {
			return errors.New("Kafka topic names cannot be empty")
		}
	}

	if o.MinFetchBytes < 1 ||
		o.MaxFetchBytes < o.MinFetchBytes ||
		o.MaxFetchPartitionBytes < o.MinFetchBytes ||
		o.MaxFetchPartitionBytes > o.MaxFetchBytes {
		return errors.New("Kafka fetch byte limits are invalid")
	}

	if o.MaxConcurrentFetches < 1 || o.MaxConcurrentFetches > 16 {
		return errors.New("Kafka max concurrent fetches must be between 1 and 16")
	}

	if o.SessionTimeout <= 0 ||
		o.HeartbeatInterval <= 0 ||
		o.RebalanceTimeout <= 0 ||
		o.FetchMaxWait <= 0 {
		return errors.New("Kafka timeout values must be positive")
	}

	if o.HeartbeatInterval >= o.SessionTimeout {
		return errors.New("Kafka heartbeat interval must be less than session timeout")
	}

	if o.MaxAttempts < 1 {
		return errors.New("maximum processing attempts must be positive")
	}

	if o.RetryInitialBackoff <= 0 ||
		o.RetryMaxBackoff < o.RetryInitialBackoff {
		return errors.New("retry backoff configuration is invalid")
	}

	if o.AttemptTimeout <= 0 {
		return errors.New("processing attempt timeout must be positive")
	}

	// Every poll must be able to finish at least one unit of work before
	// the rebalance timeout; otherwise no progress could ever be made.
	if budget := RetryBudget(
		o.MaxAttempts,
		o.RetryInitialBackoff,
		o.RetryMaxBackoff,
		o.AttemptTimeout,
	); budget > o.RebalanceTimeout {
		return fmt.Errorf(
			"worst-case processing budget %s for one unit of work exceeds the rebalance timeout %s",
			budget,
			o.RebalanceTimeout,
		)
	}

	if o.StartOffset != "earliest" && o.StartOffset != "latest" {
		return fmt.Errorf(
			"unsupported start offset %q: expected earliest or latest",
			o.StartOffset,
		)
	}

	switch o.SASLMechanism {
	case "":
		if o.Username != "" || o.Password != "" {
			return errors.New("Kafka credentials supplied without a SASL mechanism")
		}

	case "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512":
		if strings.TrimSpace(o.Username) == "" || o.Password == "" {
			return errors.New("Kafka SASL requires a username and password")
		}

		if o.SASLMechanism == "PLAIN" && !o.TLS {
			return errors.New("Kafka SASL PLAIN requires TLS")
		}

	default:
		return fmt.Errorf(
			"unsupported Kafka SASL mechanism %q",
			o.SASLMechanism,
		)
	}

	return nil
}

func (r *Runner) Ready(ctx context.Context) error {
	if r == nil || r.client == nil {
		return errors.New("Kafka consumer is not initialized")
	}

	if ctx == nil {
		return errors.New("Kafka readiness context is required")
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	stopping := r.stopping
	r.mu.Unlock()

	if stopping {
		return errors.New("Kafka consumer is stopping")
	}

	if err := r.client.Ping(ctx); err != nil {
		return fmt.Errorf("Kafka consumer readiness check: %w", err)
	}

	return nil
}

// Stop stops future Kafka polling.
//
// The currently active poll is cancelled. Records already returned by that
// poll are still processed using the Run context.
func (r *Runner) Stop() {
	if r == nil {
		return
	}

	r.mu.Lock()
	r.stopping = true
	cancel := r.pollCancel
	r.mu.Unlock()

	if cancel != nil {
		cancel()
	}
}

// Close forcefully closes the Kafka client.
//
// Application should normally call Stop, wait for Run to finish, and then
// call Close. Close is also safe to call during forced shutdown.
func (r *Runner) Close() {
	if r == nil {
		return
	}

	r.Stop()

	r.closeOnce.Do(func() {
		if r.client != nil {
			r.client.Close()
		}
	})
}

func (r *Runner) isStopping() bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.stopping
}

// Run owns the poll/process/acknowledgement lifecycle.
//
// It can only be started once. Stop cancels polling but does not cancel
// processing of records already fetched.
func (r *Runner) Run(ctx context.Context) error {
	if r == nil || r.client == nil {
		return errors.New("Kafka consumer is not initialized")
	}

	if ctx == nil {
		return errors.New("Kafka consumer run context is required")
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()

	if r.runStarted {
		r.mu.Unlock()
		return errors.New("Kafka consumer runner cannot be started more than once")
	}

	r.runStarted = true

	if r.stopping {
		r.mu.Unlock()
		return nil
	}

	pollCtx, cancelPoll := context.WithCancel(ctx)
	r.pollCancel = cancelPoll

	r.mu.Unlock()

	defer func() {
		cancelPoll()

		r.mu.Lock()
		r.pollCancel = nil
		r.mu.Unlock()
	}()

	r.logger.Info("Kafka consumer polling started")

	for {
		if ctx.Err() != nil {
			return nil
		}

		if r.isStopping() {
			return nil
		}

		fetches := r.client.PollFetches(pollCtx)

		// Parent cancellation means forced shutdown. Do not process
		// potentially incomplete fetch results; leave them uncommitted.
		if ctx.Err() != nil {
			r.client.AllowRebalance()
			return nil
		}

		// A closed client is not a recoverable polling condition.
		// During an intentional Stop, it is an expected termination.
		if fetches.IsClientClosed() {
			if r.isStopping() {
				return nil
			}

			return errors.New("Kafka consumer client was closed unexpectedly")
		}

		var nonRetriableFetchErr error

		fetches.EachError(func(
			topic string,
			partition int32,
			err error,
		) {
			if err == nil {
				return
			}

			// Stop cancels only the polling context. This is expected.
			if r.isStopping() && errors.Is(err, context.Canceled) {
				return
			}

			var kafkaErr *kerr.Error

			if errors.As(err, &kafkaErr) && !kerr.IsRetriable(err) {
				nonRetriableFetchErr = errors.Join(
					nonRetriableFetchErr,
					fmt.Errorf(
						"non-retriable fetch error for %s[%d]: %w",
						topic,
						partition,
						err,
					),
				)

				r.logger.Error(
					"non-retriable Kafka fetch error",
					"topic", topic,
					"partition", partition,
					"error", err,
				)

				return
			}

			r.logger.Warn(
				"Kafka fetch error",
				"topic", topic,
				"partition", partition,
				"retriable", kerr.IsRetriable(err),
				"error", err,
			)
		})

		rewind, processingErr := r.processFetches(ctx, fetches)

		// Records returned by this poll but deferred (poll budget used up or
		// Stop requested) are neither processed nor committed. Rewind those
		// partitions so the records are fetched again, in order, instead of
		// the client continuing after them. franz-go requires SetOffsets to
		// run from the polling goroutine before AllowRebalance.
		if processingErr == nil && len(rewind) > 0 {
			r.setOffsetsFn(rewind)
		}

		// Every poll protected by BlockRebalanceOnPoll must eventually
		// release the rebalance block.
		r.client.AllowRebalance()

		if processingErr != nil {
			if ctx.Err() != nil {
				return nil
			}

			return processingErr
		}

		if nonRetriableFetchErr != nil {
			return fmt.Errorf("Kafka fetch failed: %w", nonRetriableFetchErr)
		}

		// If Stop was requested during the poll or processing, all
		// records returned by that poll have now been handled.
		if r.isStopping() {
			return nil
		}
	}
}

// deferredError reports that a unit of work was not started because the
// poll budget was used up or Stop was requested. record is the first record
// that was not processed; it and every later record of its partition remain
// uncommitted.
type deferredError struct {
	record *kgo.Record
	reason string
}

func (e *deferredError) Error() string {
	return fmt.Sprintf(
		"processing of %s[%d]@%d deferred: %s",
		e.record.Topic,
		e.record.Partition,
		e.record.Offset,
		e.reason,
	)
}

// pollState tracks the units of work started for one poll.
type pollState struct {
	start   time.Time
	started int
}

// admitUnit decides whether a new unit of work starting with record may run
// within the current poll. The first unit of a poll is always admitted:
// validateOptions guarantees that one unit fits in the rebalance timeout,
// which guarantees progress. A later unit is admitted only if it can still
// finish, in the worst case, before the poll budget (the rebalance timeout)
// is used up. Once Stop is requested, no new unit is started; the unit in
// progress finishes.
func (r *Runner) admitUnit(poll *pollState, record *kgo.Record) error {
	if r.isStopping() {
		return &deferredError{record: record, reason: "stop requested"}
	}

	if poll.started > 0 && r.pollBudget > 0 &&
		r.now().Sub(poll.start)+r.unitBudget > r.pollBudget {
		return &deferredError{record: record, reason: "poll processing budget exhausted"}
	}

	poll.started++

	return nil
}

// processFetches processes one poll's records partition by partition, in
// order. When a unit of work is deferred, the remaining records of that
// partition and every later partition in the poll are left unprocessed and
// uncommitted; the returned map holds the offset of each such partition's
// first unprocessed record so consumption can be rewound to it.
func (r *Runner) processFetches(
	ctx context.Context,
	fetches kgo.Fetches,
) (map[string]map[int32]kgo.EpochOffset, error) {
	poll := &pollState{start: r.now()}

	var (
		rewind        map[string]map[int32]kgo.EpochOffset
		processingErr error
		deferral      *deferredError
	)

	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if processingErr != nil || len(p.Records) == 0 {
			return
		}

		first := p.Records[0]

		if deferral == nil {
			err := r.processPartitionRecords(ctx, poll, p.Records)
			if err == nil {
				return
			}

			if !errors.As(err, &deferral) {
				processingErr = err
				return
			}

			first = deferral.record
		}

		if rewind == nil {
			rewind = make(map[string]map[int32]kgo.EpochOffset)
		}

		if rewind[first.Topic] == nil {
			rewind[first.Topic] = make(map[int32]kgo.EpochOffset)
		}

		rewind[first.Topic][first.Partition] = kgo.EpochOffset{
			Epoch:  first.LeaderEpoch,
			Offset: first.Offset,
		}
	})

	if processingErr != nil {
		return nil, processingErr
	}

	if deferral != nil {
		r.logger.Warn(
			"deferring unprocessed records of this poll; they remain uncommitted and will be fetched again",
			"reason", deferral.reason,
			"first_topic", deferral.record.Topic,
			"first_partition", deferral.record.Partition,
			"first_offset", deferral.record.Offset,
			"partitions", len(rewind),
		)
	}

	return rewind, nil
}

func (r *Runner) processPartitionRecords(
	ctx context.Context,
	poll *pollState,
	records []*kgo.Record,
) error {
	if ctx == nil {
		return errors.New("processing context is required")
	}
	if len(records) == 0 {
		return nil
	}

	batchProcessor, batchOK := r.processor.(BatchProcessor)
	validator, validatorOK := r.processor.(RecordValidator)

	// Dry-run deliberately avoids batch persistence paths.
	if r.dryRun || !batchOK || !validatorOK {
		for _, record := range records {
			if err := r.processRecord(ctx, poll, record); err != nil {
				return err
			}
		}

		return nil
	}

	batch := make([]*kgo.Record, 0, len(records))

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}

		current := batch
		batch = make([]*kgo.Record, 0, len(records))

		return r.processBatch(ctx, poll, batchProcessor, current)
	}

	for _, record := range records {
		if err := validator.ValidateRecord(ctx, record); err != nil {
			// Finish preceding valid records before handling the
			// invalid record. This preserves partition order.
			if flushErr := flush(); flushErr != nil {
				return flushErr
			}

			if processErr := r.processRecord(ctx, poll, record); processErr != nil {
				return processErr
			}

			continue
		}

		batch = append(batch, record)
	}

	return flush()
}

func (r *Runner) processBatch(
	ctx context.Context,
	poll *pollState,
	processor BatchProcessor,
	records []*kgo.Record,
) error {
	if ctx == nil {
		return errors.New("processing context is required")
	}

	if len(records) == 0 {
		return nil
	}

	if err := r.admitUnit(poll, records[0]); err != nil {
		return err
	}

	var processErr error
	attempts := 0

	for attempt := 1; attempt <= r.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		attempts = attempt

		attemptCtx, cancelAttempt := context.WithTimeout(ctx, r.attemptTimeout)
		processErr = processor.ProcessBatch(attemptCtx, records)
		cancelAttempt()

		if processErr == nil {
			last := records[len(records)-1]

			r.logger.Info(
				"event batch processed",
				"topic", last.Topic,
				"partition", last.Partition,
				"records", len(records),
				"last_offset", last.Offset,
				"attempt", attempts,
			)

			return r.commit(ctx, last)
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		if IsFatal(processErr) {
			return fmt.Errorf(
				"fatal batch processing error: %w",
				processErr,
			)
		}

		if IsPermanent(processErr) || attempt == r.maxAttempts {
			break
		}

		delay := jitter(r.backoff(attempt))

		r.logger.Warn(
			"transient batch processing failure; retrying",
			"topic", records[0].Topic,
			"partition", records[0].Partition,
			"records", len(records),
			"attempt", attempt,
			"retry_in", delay,
			"error", processErr,
		)

		if err := wait(ctx, delay); err != nil {
			return err
		}
	}

	// A transient batch failure (for example a sink outage) says nothing
	// about individual records. Do not fall back to per-record processing,
	// which could route healthy records to the DLQ and commit them. Keep the
	// original batch boundaries and leave every offset in the batch
	// uncommitted so the whole batch is replayed.
	if !IsPermanent(processErr) {
		return fmt.Errorf(
			"batch processing exhausted %d attempts; offsets remain uncommitted: %w",
			attempts,
			processErr,
		)
	}

	// A permanent batch failure is caused by record content. Isolate the
	// offending record(s) by processing individually. Replay of records
	// that were already persisted is tolerated by the sinks' idempotency.
	r.logger.Warn(
		"batch processing failed permanently; falling back to individual records",
		"topic", records[0].Topic,
		"partition", records[0].Partition,
		"records", len(records),
		"attempts", attempts,
		"error", processErr,
	)

	for _, record := range records {
		if err := r.processRecord(ctx, poll, record); err != nil {
			return err
		}
	}

	return nil
}

func (r *Runner) processRecord(
	ctx context.Context,
	poll *pollState,
	record *kgo.Record,
) error {
	if ctx == nil {
		return errors.New("processing context is required")
	}

	if record == nil {
		return errors.New("cannot process nil Kafka record")
	}

	if err := r.admitUnit(poll, record); err != nil {
		return err
	}

	var processErr error
	attempts := 0

	for attempt := 1; attempt <= r.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		attempts = attempt

		attemptCtx, cancelAttempt := context.WithTimeout(ctx, r.attemptTimeout)
		processErr = r.processor.Process(attemptCtx, record)
		cancelAttempt()

		if processErr == nil {
			message := "event processed"

			if r.dryRun {
				message = "event validated in dry-run mode"
			}

			r.logger.Info(
				message,
				"topic", record.Topic,
				"partition", record.Partition,
				"offset", record.Offset,
				"key_bytes", len(record.Key),
				"payload_bytes", len(record.Value),
				"attempt", attempts,
				"dry_run", r.dryRun,
			)

			if r.dryRun {
				return nil
			}

			return r.commit(ctx, record)
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		if IsFatal(processErr) {
			return fmt.Errorf(
				"fatal processing dependency error for %s[%d]@%d: %w",
				record.Topic,
				record.Partition,
				record.Offset,
				processErr,
			)
		}

		if IsPermanent(processErr) || attempt == r.maxAttempts {
			break
		}

		delay := jitter(r.backoff(attempt))

		r.logger.Warn(
			"transient processing failure; retrying",
			"topic", record.Topic,
			"partition", record.Partition,
			"offset", record.Offset,
			"attempt", attempt,
			"retry_in", delay,
			"error", processErr,
		)

		if err := wait(ctx, delay); err != nil {
			return err
		}
	}

	if r.dryRun {
		r.logger.Error(
			"event processing failed in dry-run mode; offset remains uncommitted",
			"topic", record.Topic,
			"partition", record.Partition,
			"offset", record.Offset,
			"attempts", attempts,
			"error", processErr,
		)

		return nil
	}

	if r.deadLetter == nil {
		return fmt.Errorf(
			"processing failed for %s[%d]@%d and no DLQ publisher is configured: %w",
			record.Topic,
			record.Partition,
			record.Offset,
			processErr,
		)
	}

	// Only a permanent, record-specific failure may be routed to the DLQ.
	// A transient failure that exhausted its attempts is an operational
	// problem: return an error and leave the offset uncommitted so the
	// record is replayed after the dependency recovers.
	if !IsPermanent(processErr) {
		return fmt.Errorf(
			"processing %s[%d]@%d exhausted %d attempts; offset remains uncommitted: %w",
			record.Topic,
			record.Partition,
			record.Offset,
			attempts,
			processErr,
		)
	}

	failure := Failure{
		Attempt:   attempts,
		FailedAt:  time.Now().UTC(),
		Err:       processErr,
		ErrorType: FailureTypePermanent,
	}

	if err := r.deadLetter.Publish(ctx, record, failure); err != nil {
		return fmt.Errorf(
			"publish failed record %s[%d]@%d to DLQ: %w",
			record.Topic,
			record.Partition,
			record.Offset,
			err,
		)
	}

	r.logger.Error(
		"event routed to dead-letter topic",
		"topic", record.Topic,
		"partition", record.Partition,
		"offset", record.Offset,
		"attempts", attempts,
		"error_type", failure.ErrorType,
		"error", processErr,
	)

	// Source acknowledgement happens only after the DLQ publisher
	// has received broker acknowledgement.
	return r.commit(ctx, record)
}

func (r *Runner) commit(
	ctx context.Context,
	record *kgo.Record,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if r.commitFn == nil {
		return errors.New("Kafka offset commit function is not initialized")
	}

	// Bound the commit like any other external operation. On timeout the
	// broker may or may not have applied the commit; it is reported as a
	// failure, never as success. The caller stops without further commits,
	// so the records are replayed unless the commit did land: at-least-once.
	commitCtx, cancel := context.WithTimeout(ctx, r.attemptTimeout)
	defer cancel()

	if err := r.commitFn(commitCtx, record); err != nil {
		outcome := "commit failed"
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			outcome = "commit timed out; broker outcome unknown"
		}

		return fmt.Errorf(
			"%s for %s[%d]@%d: %w",
			outcome,
			record.Topic,
			record.Partition,
			record.Offset,
			err,
		)
	}

	return nil
}

// wait waits for a retry delay but remains interruptible by context cancellation.
func wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()

	case <-timer.C:
		return nil
	}
}

// jitter returns a delay in the range [50%, 100%] of the supplied delay.
// This reduces synchronized retry attempts across consumer instances.
func jitter(delay time.Duration) time.Duration {
	if delay <= time.Nanosecond {
		return delay
	}

	minimum := delay / 2

	return minimum + time.Duration(
		rand.Int63n(int64(delay-minimum)+1),
	)
}

func (r *Runner) backoff(attempt int) time.Duration {
	return backoffDelay(r.initialBackoff, r.maxBackoff, attempt)
}

// backoffDelay returns the un-jittered retry delay after the given attempt.
// Jitter only ever shortens this delay.
func backoffDelay(initial, maximum time.Duration, attempt int) time.Duration {
	delay := initial

	for i := 1; i < attempt; i++ {
		if delay >= maximum/2 {
			return maximum
		}

		delay *= 2
	}

	if delay > maximum {
		return maximum
	}

	return delay
}

// RetryBudget returns the worst-case time one unit of work (a batch, or a
// single record including its DLQ publication) can occupy the poll loop:
// every attempt running to its timeout, every un-jittered backoff, one DLQ
// publication and one offset commit, each bounded by the attempt timeout.
//
// A poll can contain several units; the poll loop admits a new unit only
// while this budget still fits in the rebalance timeout (see admitUnit).
func RetryBudget(
	maxAttempts int,
	initialBackoff time.Duration,
	maxBackoff time.Duration,
	attemptTimeout time.Duration,
) time.Duration {
	budget := time.Duration(maxAttempts) * attemptTimeout

	for attempt := 1; attempt < maxAttempts; attempt++ {
		budget += backoffDelay(initialBackoff, maxBackoff, attempt)
	}

	// One DLQ publication and one offset commit.
	return budget + 2*attemptTimeout
}

// PasswordFromEnv is retained temporarily for compatibility with the
// existing bootstrap implementation. Credential resolution belongs
// in bootstrap and will be moved there during the Build refactor.
func PasswordFromEnv(name string) (string, error) {
	if name == "" {
		return "", nil
	}

	value, ok := os.LookupEnv(name)

	if !ok || value == "" {
		return "", fmt.Errorf(
			"Kafka password environment variable %q is not set",
			name,
		)
	}

	return value, nil
}
