package dlq

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/observa-platform/observa/services/processing-consumer/internal/consumer"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

const (
	headerDLQOriginalTopic     = "observa_dlq_original_topic"
	headerDLQOriginalPartition = "observa_dlq_original_partition"
	headerDLQOriginalOffset    = "observa_dlq_original_offset"
	headerDLQFailedAt          = "observa_dlq_failed_at"
	headerDLQAttempts          = "observa_dlq_attempts"
	headerDLQErrorType         = "observa_dlq_error_type"
	headerDLQError             = "observa_dlq_error"

	maxDLQErrorBytes = 4096
)

var (
	ErrPublisherClosed = errors.New("DLQ publisher is closed")
)

// KafkaPublisher publishes failed source records to a dedicated Kafka topic.
//
// Publish returns nil only after the broker acknowledges the DLQ record.
type KafkaPublisher struct {
	client          *kgo.Client
	topic           string
	deliveryTimeout time.Duration

	mu       sync.Mutex
	closed   bool
	inflight sync.WaitGroup

	closeOnce sync.Once
}

type Options struct {
	Brokers       []string
	Topic         string
	ClientID      string
	TLS           bool
	SASLMechanism string
	Username      string
	Password      string

	// DeliveryTimeout bounds one publication. A publication that is not
	// acknowledged within it fails, so the source offset is not committed.
	DeliveryTimeout time.Duration
}

func NewKafkaPublisher(o Options) (*KafkaPublisher, error) {
	if err := validateOptions(o); err != nil {
		return nil, fmt.Errorf("invalid DLQ publisher options: %w", err)
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(o.Brokers...),
		kgo.ClientID(o.ClientID),

		// Require acknowledgement from all in-sync replicas.
		kgo.RequiredAcks(kgo.AllISRAcks()),

		// Retry transient producer failures.
		kgo.RecordRetries(10),

		// Fail records that cannot be delivered in time instead of
		// buffering them indefinitely. With idempotent production,
		// franz-go enforces this only when it is safe to fail the record.
		kgo.RecordDeliveryTimeout(o.DeliveryTimeout),

		kgo.DialTimeout(5 * time.Second),
	}

	if o.TLS {
		opts = append(opts,
			kgo.DialTLSConfig(&tls.Config{
				MinVersion: tls.VersionTLS12,
			}),
		)
	}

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
		return nil, fmt.Errorf("create DLQ Kafka producer: %w", err)
	}

	return &KafkaPublisher{
		client:          client,
		topic:           o.Topic,
		deliveryTimeout: o.DeliveryTimeout,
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

	if strings.TrimSpace(o.Topic) == "" {
		return errors.New("DLQ topic is required")
	}

	if strings.TrimSpace(o.ClientID) == "" {
		return errors.New("DLQ Kafka client ID is required")
	}

	// franz-go rejects record delivery timeouts below one second (zero
	// would mean unlimited, which is not acceptable here).
	if o.DeliveryTimeout < time.Second {
		return errors.New("DLQ delivery timeout must be at least 1s")
	}

	switch o.SASLMechanism {
	case "":
		if o.Username != "" || o.Password != "" {
			return errors.New(
				"DLQ Kafka credentials supplied without a SASL mechanism",
			)
		}

	case "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512":
		if strings.TrimSpace(o.Username) == "" || o.Password == "" {
			return errors.New(
				"DLQ Kafka SASL requires a username and password",
			)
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

// Ready verifies that the Kafka producer can communicate with a broker.
//
// Client construction alone does not prove broker connectivity.
func (p *KafkaPublisher) Ready(ctx context.Context) error {
	if ctx == nil {
		return errors.New("context is required")
	}
	if p == nil || p.client == nil {
		return errors.New("DLQ Kafka producer is not initialized")
	}

	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()

	if closed {
		return ErrPublisherClosed
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if err := p.client.Ping(ctx); err != nil {
		return fmt.Errorf("DLQ Kafka producer readiness check: %w", err)
	}

	return nil
}

// Publish publishes a failed source record and waits for broker acknowledgement.
func (p *KafkaPublisher) Publish(
	ctx context.Context,
	source *kgo.Record,
	failure consumer.Failure,
) error {
	if ctx == nil {
		return errors.New("context is required")
	}
	if p == nil || p.client == nil {
		return errors.New("DLQ Kafka producer is not initialized")
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	record, err := buildRecord(p.topic, source, failure)
	if err != nil {
		return fmt.Errorf("build DLQ record: %w", err)
	}

	// Register the publish operation before starting it.
	// Shutdown prevents new registrations before waiting for existing ones.
	p.mu.Lock()

	if p.closed {
		p.mu.Unlock()
		return ErrPublisherClosed
	}

	p.inflight.Add(1)
	p.mu.Unlock()

	defer p.inflight.Done()

	// The publication must be acknowledged within the delivery timeout.
	// A cancelled or timed-out record is reported as an error, never as
	// success, so the caller does not commit the source offset.
	publishCtx, cancel := context.WithTimeout(ctx, p.deliveryTimeout)
	defer cancel()

	if err := p.client.ProduceSync(publishCtx, record).FirstErr(); err != nil {
		return fmt.Errorf(
			"Kafka DLQ publish was not acknowledged: %w",
			err,
		)
	}

	return nil
}

// buildRecord preserves the original event and adds DLQ diagnostic metadata.
func buildRecord(
	topic string,
	source *kgo.Record,
	failure consumer.Failure,
) (*kgo.Record, error) {
	if source == nil {
		return nil, errors.New("source Kafka record is nil")
	}

	if strings.TrimSpace(topic) == "" {
		return nil, errors.New("DLQ topic is required")
	}

	if strings.TrimSpace(source.Topic) == "" {
		return nil, errors.New("source Kafka topic is required")
	}

	if source.Offset < 0 {
		return nil, errors.New("source Kafka offset cannot be negative")
	}

	if failure.Attempt < 1 {
		return nil, errors.New("DLQ failure attempt must be positive")
	}

	if failure.FailedAt.IsZero() {
		return nil, errors.New("DLQ failure timestamp is required")
	}

	errorType := strings.TrimSpace(string(failure.ErrorType))

	switch failure.ErrorType {
	case consumer.FailureTypePermanent,
		consumer.FailureTypeTransientExhausted:
	default:
		return nil, fmt.Errorf(
			"unsupported DLQ failure type %q",
			errorType,
		)
	}

	headers := make(
		[]kgo.RecordHeader,
		0,
		len(source.Headers)+7,
	)

	for _, header := range source.Headers {
		headers = append(headers, kgo.RecordHeader{
			Key:   header.Key,
			Value: append([]byte(nil), header.Value...),
		})
	}

	headers = append(headers,
		kgo.RecordHeader{
			Key:   headerDLQOriginalTopic,
			Value: []byte(source.Topic),
		},
		kgo.RecordHeader{
			Key:   headerDLQOriginalPartition,
			Value: []byte(strconv.FormatInt(int64(source.Partition), 10)),
		},
		kgo.RecordHeader{
			Key:   headerDLQOriginalOffset,
			Value: []byte(strconv.FormatInt(source.Offset, 10)),
		},
		kgo.RecordHeader{
			Key:   headerDLQFailedAt,
			Value: []byte(failure.FailedAt.UTC().Format(time.RFC3339Nano)),
		},
		kgo.RecordHeader{
			Key:   headerDLQAttempts,
			Value: []byte(strconv.Itoa(failure.Attempt)),
		},
		kgo.RecordHeader{
			Key:   headerDLQErrorType,
			Value: []byte(errorType),
		},
	)

	if failure.Err != nil {
		message := failure.Err.Error()

		if len(message) > maxDLQErrorBytes {
			message = message[:maxDLQErrorBytes]
		}

		headers = append(headers, kgo.RecordHeader{
			Key:   headerDLQError,
			Value: []byte(message),
		})
	}

	return &kgo.Record{
		Topic:     topic,
		Key:       append([]byte(nil), source.Key...),
		Value:     append([]byte(nil), source.Value...),
		Headers:   headers,
		Timestamp: source.Timestamp,
	}, nil
}

// Shutdown prevents new publications, waits for existing publications,
// flushes the producer and closes its Kafka client.
func (p *KafkaPublisher) Shutdown(ctx context.Context) error {
	if ctx == nil {
		return errors.New("context is required")
	}
	if p == nil || p.client == nil {
		return nil
	}

	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()

	drained := make(chan struct{})

	go func() {
		p.inflight.Wait()
		close(drained)
	}()

	select {
	case <-drained:
		// All active publications have completed.

	case <-ctx.Done():
		// Force-close the producer so blocked operations can terminate.
		p.Close()

		return fmt.Errorf(
			"timed out waiting for in-flight DLQ publications: %w",
			ctx.Err(),
		)
	}

	flushErr := p.client.Flush(ctx)

	p.Close()

	if flushErr != nil {
		return fmt.Errorf("flush DLQ producer: %w", flushErr)
	}

	return nil
}

// Close forcefully closes the producer. It is safe to call more than once.
func (p *KafkaPublisher) Close() {
	if p == nil {
		return
	}

	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()

	p.closeOnce.Do(func() {
		if p.client != nil {
			p.client.Close()
		}
	})
}
