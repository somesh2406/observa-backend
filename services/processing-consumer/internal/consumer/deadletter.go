package consumer

import (
	"context"
	"errors"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// FailureType describes why a record is being routed to the dead-letter topic.
type FailureType string

const (
	// FailureTypePermanent means the record cannot succeed through retry.
	FailureTypePermanent FailureType = "permanent"

	// FailureTypeTransientExhausted means all configured retry attempts failed.
	FailureTypeTransientExhausted FailureType = "transient_exhausted"
)

// DeadLetterPublisher publishes a failed source record to the DLQ.
//
// Implementations must return nil only after the broker acknowledges
// the DLQ record. A successful local enqueue is not sufficient.
type DeadLetterPublisher interface {
	Publish(
		ctx context.Context,
		record *kgo.Record,
		failure Failure,
	) error
}

// Failure contains the processing failure details required for DLQ publication.
type Failure struct {
	// Attempt is the number of processing attempts performed.
	Attempt int

	// FailedAt is the UTC time when processing was finally abandoned.
	FailedAt time.Time

	// ErrorType identifies why the record was routed to the DLQ.
	ErrorType FailureType

	// Err is the underlying processing error.
	Err error
}

// PermanentError marks an error that retrying will not resolve.
//
// Examples include invalid event payloads and unsupported contract versions.
type PermanentError struct {
	Err error
}

func (e *PermanentError) Error() string {
	if e == nil || e.Err == nil {
		return "permanent processing error"
	}

	return e.Err.Error()
}

func (e *PermanentError) Unwrap() error {
	if e == nil {
		return nil
	}

	return e.Err
}

// Permanent marks an error as non-retryable.
//
// Permanent(nil) returns nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}

	return &PermanentError{
		Err: err,
	}
}

// IsPermanent reports whether err contains a PermanentError.
//
// errors.As allows this classification to survive error wrapping.
func IsPermanent(err error) bool {
	var target *PermanentError

	return errors.As(err, &target) && target != nil
}

// FatalError is implemented by errors that require the processing service
// to stop rather than retry or route the record to the DLQ.
type FatalError interface {
	error
	Fatal() bool
}

// IsFatal reports whether err contains an error classified as fatal.
func IsFatal(err error) bool {
	var target FatalError

	return errors.As(err, &target) && target != nil && target.Fatal()
}
