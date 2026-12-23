package consumer

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/observa-platform/observa/libs/eventcontract"
	"github.com/observa-platform/observa/services/processing-consumer/internal/clickhousestore"
	"github.com/observa-platform/observa/services/processing-consumer/internal/icebergstore"
	"github.com/twmb/franz-go/pkg/kgo"
)

type clickHouseEventWriter interface {
	WriteBatch(context.Context, []icebergstore.EventRecord) error
}

// DualSinkProcessor writes each source batch to Iceberg and ClickHouse.
//
// Iceberg is written first. Kafka acknowledgement is allowed only after both
// sinks succeed. This is at-least-once delivery, not a distributed transaction:
// both sinks must tolerate replay after partial success.
type DualSinkProcessor struct {
	iceberg    eventWriter
	clickhouse clickHouseEventWriter
}

func NewDualSinkProcessor(
	iceberg eventWriter,
	clickhouse clickHouseEventWriter,
) (*DualSinkProcessor, error) {
	if isNilDualSinkDependency(iceberg) {
		return nil, errors.New("Iceberg writer is required")
	}

	if isNilDualSinkDependency(clickhouse) {
		return nil, errors.New("ClickHouse writer is required")
	}

	return &DualSinkProcessor{
		iceberg:    iceberg,
		clickhouse: clickhouse,
	}, nil
}

func (p *DualSinkProcessor) Durable() bool {
	return true
}

func (p *DualSinkProcessor) ValidateRecord(
	ctx context.Context,
	record *kgo.Record,
) error {
	if p == nil {
		return errors.New("dual-sink processor is nil")
	}

	if ctx == nil {
		return errors.New("validation context is required")
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if err := (ContractValidator{}).ValidateRecord(ctx, record); err != nil {
		return err
	}

	// Apply the ClickHouse projection's constraints during validation, so a
	// record ClickHouse cannot store is rejected before either sink writes
	// it. This uses the same normalization the ClickHouse writer performs.
	event, err := eventcontract.Decode(record.Value)
	if err != nil {
		return Permanent(fmt.Errorf("decode validated event: %w", err))
	}

	if err := clickhousestore.ValidateRecord(record, event); err != nil {
		return Permanent(fmt.Errorf("validate ClickHouse projection: %w", err))
	}

	return nil
}

func (p *DualSinkProcessor) Process(
	ctx context.Context,
	record *kgo.Record,
) error {
	return p.ProcessBatch(ctx, []*kgo.Record{record})
}

func (p *DualSinkProcessor) ProcessBatch(
	ctx context.Context,
	records []*kgo.Record,
) error {
	if p == nil {
		return errors.New("dual-sink processor is nil")
	}

	if ctx == nil {
		return errors.New("processing context is required")
	}

	if err := ctx.Err(); err != nil {
		return fmt.Errorf("dual-sink processing cancelled: %w", err)
	}

	if len(records) == 0 {
		return nil
	}

	items := make([]icebergstore.EventRecord, 0, len(records))

	// Validate and decode the entire batch before writing to either sink.
	// This prevents a malformed record late in the batch from causing an
	// avoidable partial write to Iceberg.
	for index, record := range records {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf(
				"dual-sink batch cancelled while validating record %d: %w",
				index,
				err,
			)
		}

		if record == nil {
			return Permanent(fmt.Errorf(
				"record %d is nil",
				index,
			))
		}

		if err := p.ValidateRecord(ctx, record); err != nil {
			return fmt.Errorf(
				"validate record at batch index %d: %w",
				index,
				err,
			)
		}

		event, err := eventcontract.Decode(record.Value)
		if err != nil {
			return Permanent(fmt.Errorf(
				"decode validated event at batch index %d: %w",
				index,
				err,
			))
		}

		items = append(items, icebergstore.EventRecord{
			Record: record,
			Event:  event,
		})
	}

	// Sink 1: Iceberg.
	//
	// Iceberg maintains the Kafka checkpoint used by this processing
	// strategy. If this succeeds but ClickHouse fails, Kafka offsets remain
	// uncommitted. On replay, Iceberg must safely recognize its committed
	// offsets while ClickHouse receives the records again.
	if err := ctx.Err(); err != nil {
		return fmt.Errorf(
			"dual-sink processing cancelled before Iceberg write: %w",
			err,
		)
	}

	if err := p.iceberg.WriteBatch(ctx, items); err != nil {
		if errors.Is(err, icebergstore.ErrInvalidEvidenceReference) ||
			errors.Is(err, icebergstore.ErrInvalidRecord) {
			return Permanent(fmt.Errorf(
				"persist event batch to Iceberg: %w",
				err,
			))
		}

		return fmt.Errorf("persist event batch to Iceberg: %w", err)
	}

	// Sink 2: ClickHouse.
	//
	// Never acknowledge the Kafka batch if this write fails. The batch will
	// be replayed, so ClickHouse persistence must be idempotent.
	if err := ctx.Err(); err != nil {
		return fmt.Errorf(
			"dual-sink processing cancelled after Iceberg write and before ClickHouse write: %w",
			err,
		)
	}

	if err := p.clickhouse.WriteBatch(ctx, items); err != nil {
		// Iceberg may already hold this batch. Only a normalization
		// failure is record-specific (ValidateRecord normally rejects it
		// before Iceberg is written); it isolates the offending record via
		// per-record processing, made replay-safe by Iceberg's dedup-key
		// check. Server rejections (HTTPError) are fatal or transient and
		// never route records to the DLQ.
		if errors.Is(err, clickhousestore.ErrInvalidRecord) {
			return Permanent(fmt.Errorf(
				"persist event batch to ClickHouse: %w",
				err,
			))
		}

		return fmt.Errorf("persist event batch to ClickHouse: %w", err)
	}

	return nil
}

// isNilDualSinkDependency detects both nil interfaces and interfaces
// containing typed nil pointers or other nil-able values.
func isNilDualSinkDependency(value any) bool {
	if value == nil {
		return true
	}

	v := reflect.ValueOf(value)

	switch v.Kind() {
	case reflect.Chan,
		reflect.Func,
		reflect.Interface,
		reflect.Map,
		reflect.Ptr,
		reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

var (
	_ Processor        = (*DualSinkProcessor)(nil)
	_ DurableProcessor = (*DualSinkProcessor)(nil)
	_ RecordValidator  = (*DualSinkProcessor)(nil)
	_ BatchProcessor   = (*DualSinkProcessor)(nil)
)
