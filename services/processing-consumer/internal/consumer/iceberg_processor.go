package consumer

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/observa-platform/observa/libs/eventcontract"
	"github.com/observa-platform/observa/services/processing-consumer/internal/icebergstore"
	"github.com/twmb/franz-go/pkg/kgo"
)

// eventWriter is the persistence contract required by IcebergProcessor.
// Keeping this interface small allows tests to inject a fake writer.
type eventWriter interface {
	Write(
		ctx context.Context,
		record *kgo.Record,
		event eventcontract.Event,
	) error

	WriteBatch(
		ctx context.Context,
		records []icebergstore.EventRecord,
	) error
}

// IcebergProcessor validates Kafka records and persists them to Iceberg.
type IcebergProcessor struct {
	writer eventWriter
}

// NewIcebergProcessor constructs an Iceberg-backed processor.
func NewIcebergProcessor(writer eventWriter) (*IcebergProcessor, error) {
	if isNilEventWriter(writer) {
		return nil, errors.New("Iceberg event writer is required")
	}

	return &IcebergProcessor{
		writer: writer,
	}, nil
}

// Durable reports whether successful processing means the event has
// been handed to the durable Iceberg persistence layer.
func (p *IcebergProcessor) Durable() bool {
	return true
}

// ValidateRecord validates the Kafka record against the Observa event contract.
func (p *IcebergProcessor) ValidateRecord(
	ctx context.Context,
	record *kgo.Record,
) error {
	if p == nil || isNilEventWriter(p.writer) {
		return errors.New("Iceberg processor is not initialized")
	}

	return (ContractValidator{}).ValidateRecord(ctx, record)
}

// Process validates and persists one Kafka record.
func (p *IcebergProcessor) Process(
	ctx context.Context,
	record *kgo.Record,
) error {
	if p == nil || isNilEventWriter(p.writer) {
		return errors.New("Iceberg processor is not initialized")
	}

	if ctx == nil {
		return errors.New("processing context is required")
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if err := p.ValidateRecord(ctx, record); err != nil {
		return err
	}

	event, err := eventcontract.Decode(record.Value)
	if err != nil {
		// Validation should already have caught this. Keep the
		// classification permanent if decoding nevertheless fails.
		return Permanent(fmt.Errorf("decode event for Iceberg: %w", err))
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if err := p.writer.Write(ctx, record, event); err != nil {
		if errors.Is(err, icebergstore.ErrInvalidEvidenceReference) ||
			errors.Is(err, icebergstore.ErrInvalidRecord) {
			return Permanent(err)
		}

		return fmt.Errorf("write event to Iceberg: %w", err)
	}

	return nil
}

// ProcessBatch validates and persists a batch of Kafka records.
//
// The caller is responsible for providing records from the same Kafka
// partition in offset order. This processor preserves that order.
func (p *IcebergProcessor) ProcessBatch(
	ctx context.Context,
	records []*kgo.Record,
) error {
	if p == nil || isNilEventWriter(p.writer) {
		return errors.New("Iceberg processor is not initialized")
	}

	if ctx == nil {
		return errors.New("processing context is required")
	}

	if len(records) == 0 {
		return nil
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	batch := make([]icebergstore.EventRecord, 0, len(records))

	for index, record := range records {
		if err := ctx.Err(); err != nil {
			return err
		}

		if record == nil {
			return Permanent(fmt.Errorf(
				"Kafka batch contains nil record at index %d",
				index,
			))
		}

		if err := p.ValidateRecord(ctx, record); err != nil {
			return fmt.Errorf(
				"validate Kafka record at batch index %d: %w",
				index,
				err,
			)
		}

		event, err := eventcontract.Decode(record.Value)
		if err != nil {
			return Permanent(fmt.Errorf(
				"decode Kafka record at batch index %d: %w",
				index,
				err,
			))
		}

		batch = append(batch, icebergstore.EventRecord{
			Record: record,
			Event:  event,
		})
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if err := p.writer.WriteBatch(ctx, batch); err != nil {
		if errors.Is(err, icebergstore.ErrInvalidEvidenceReference) ||
			errors.Is(err, icebergstore.ErrInvalidRecord) {
			return Permanent(err)
		}

		return fmt.Errorf("write event batch to Iceberg: %w", err)
	}

	return nil
}

// isNilEventWriter detects both a nil interface and an interface
// containing a typed nil pointer.
func isNilEventWriter(writer eventWriter) bool {
	if writer == nil {
		return true
	}

	value := reflect.ValueOf(writer)

	switch value.Kind() {
	case reflect.Chan,
		reflect.Func,
		reflect.Interface,
		reflect.Map,
		reflect.Ptr,
		reflect.Slice:
		return value.IsNil()

	default:
		return false
	}
}

var (
	_ Processor        = (*IcebergProcessor)(nil)
	_ DurableProcessor = (*IcebergProcessor)(nil)
	_ RecordValidator  = (*IcebergProcessor)(nil)
	_ BatchProcessor   = (*IcebergProcessor)(nil)
)
