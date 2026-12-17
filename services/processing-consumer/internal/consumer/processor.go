package consumer

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/observa-platform/observa/libs/eventcontract"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	headerTenantID        = "observa_tenant_id"
	headerSourceID        = "observa_source_id"
	headerIngestionID     = "observa_ingestion_id"
	headerReceivedAt      = "observa_received_at"
	headerContractVersion = "observa_contract_version"
)

// Processor processes an individual Kafka record.
//
// Returning nil means processing completed successfully.
// Whether that success is safe to acknowledge is defined separately
// by the DurableProcessor capability.
type Processor interface {
	Process(context.Context, *kgo.Record) error
}

// DurableProcessor declares whether successful processing is durable
// enough for the consumer to commit the source Kafka offset.
//
// This is an explicit capability, not an assumption based on the
// existence of a Processor implementation.
type DurableProcessor interface {
	Processor
	Durable() bool
}

// RecordValidator validates an individual record before it is included
// in a batch.
//
// Validation must be deterministic and must not produce external side effects.
type RecordValidator interface {
	ValidateRecord(context.Context, *kgo.Record) error
}

// BatchProcessor processes multiple records together.
//
// A nil result means every record in the batch has been durably processed.
//
// Implementations must tolerate replay of the entire batch. A failed batch
// may already have produced partial external side effects, so callers must
// not assume that an error means nothing was persisted.
type BatchProcessor interface {
	ProcessBatch(context.Context, []*kgo.Record) error
}

// ContractValidator validates the Observa ingestion event contract
// and the trusted Kafka metadata attached during ingestion.
//
// It does not persist events and must never be used to authorize
// source offset commits.
type ContractValidator struct{}

// Durable explicitly declares that validation alone is not durable processing.
func (ContractValidator) Durable() bool {
	return false
}

// Process implements Processor by performing contract validation only.
func (v ContractValidator) Process(
	ctx context.Context,
	record *kgo.Record,
) error {
	return v.ValidateRecord(ctx, record)
}

// ValidateRecord validates the event payload and trusted Kafka metadata.
func (ContractValidator) ValidateRecord(
	ctx context.Context,
	record *kgo.Record,
) error {
	if ctx == nil {
		return errors.New("validation context is required")
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if record == nil {
		return Permanent(errors.New("nil Kafka record"))
	}

	// JSON text must be UTF-8 (RFC 8259). encoding/json does not reject
	// invalid UTF-8 inside strings; it silently substitutes U+FFFD, so the
	// decoded event and any re-encoded copy would differ from the raw bytes
	// covered by the evidence hash. Reject such records before any sink.
	if !utf8.Valid(record.Value) {
		return Permanent(errors.New("event payload is not valid UTF-8"))
	}

	if !utf8.Valid(record.Key) {
		return Permanent(errors.New("Kafka key is not valid UTF-8"))
	}

	event, err := eventcontract.Decode(record.Value)
	if err != nil {
		return Permanent(fmt.Errorf("validate CloudEvent: %w", err))
	}

	metadata := make(map[string]string, len(record.Headers))
	seenObservaHeaders := make(map[string]struct{}, len(record.Headers))

	for _, header := range record.Headers {
		if isObservaHeader(header.Key) {
			if _, exists := seenObservaHeaders[header.Key]; exists {
				return Permanent(
					fmt.Errorf("duplicate Observa metadata header %q", header.Key),
				)
			}

			// Observa headers are persisted as text by both sinks.
			if !utf8.Valid(header.Value) {
				return Permanent(
					fmt.Errorf("Observa metadata header %q is not valid UTF-8", header.Key),
				)
			}

			seenObservaHeaders[header.Key] = struct{}{}
		}

		// Unrelated Kafka headers may legitimately repeat.
		metadata[header.Key] = string(header.Value)
	}

	requiredHeaders := []string{
		headerTenantID,
		headerSourceID,
		headerIngestionID,
		headerReceivedAt,
		headerContractVersion,
	}

	for _, name := range requiredHeaders {
		value := strings.TrimSpace(metadata[name])

		if value == "" {
			return Permanent(
				fmt.Errorf("required Kafka metadata header %q is missing or blank", name),
			)
		}

		metadata[name] = value
	}

	if metadata[headerContractVersion] != "1" {
		return Permanent(
			fmt.Errorf(
				"unsupported Kafka contract version %q",
				metadata[headerContractVersion],
			),
		)
	}

	if _, err := time.Parse(
		time.RFC3339Nano,
		metadata[headerReceivedAt],
	); err != nil {
		return Permanent(
			fmt.Errorf("invalid Kafka received-at header: %w", err),
		)
	}

	expectedKey := metadata[headerTenantID] + ":" + metadata[headerSourceID]

	if event.Data.Context != nil && event.Data.Context.SessionID != nil {
		sessionID := strings.TrimSpace(*event.Data.Context.SessionID)

		if sessionID != "" {
			expectedKey += ":" + sessionID
		}
	}

	if string(record.Key) != expectedKey {
		return Permanent(
			errors.New(
				"Kafka key does not match trusted tenant/source/session metadata",
			),
		)
	}

	return nil
}

func isObservaHeader(key string) bool {
	switch key {
	case headerTenantID,
		headerSourceID,
		headerIngestionID,
		headerReceivedAt,
		headerContractVersion,
		"observa_evidence_bucket",
		"observa_evidence_key",
		"observa_evidence_version_id",
		"observa_evidence_sha256",
		"observa_evidence_size":
		return true
	default:
		return false
	}
}
