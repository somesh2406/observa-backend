package consumer

import (
	"bytes"
	"context"
	"testing"

	"github.com/observa-platform/observa/libs/eventcontract"
	"github.com/observa-platform/observa/services/processing-consumer/internal/testevent"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestContractValidatorAcceptsValidRecord(t *testing.T) {
	record := testevent.Record(0, 1, testevent.Options{})
	if err := (ContractValidator{}).ValidateRecord(context.Background(), record); err != nil {
		t.Fatalf("valid record rejected: %v", err)
	}
}

// encoding/json silently replaces invalid UTF-8 inside JSON strings with
// U+FFFD, so the shared contract decoder alone does not catch it. The
// consumer must reject it before any sink persists an altered copy.
func TestContractValidatorRejectsInvalidUTF8Payload(t *testing.T) {
	payload := bytes.Replace(testevent.Payload("evt-1", ""), []byte("evt-1"), []byte("evt-\xff1"), 1)

	if _, err := eventcontract.Decode(payload); err != nil {
		t.Fatalf("precondition: expected eventcontract.Decode to accept invalid UTF-8 inside strings, got %v", err)
	}

	record := testevent.Record(0, 1, testevent.Options{Payload: payload})
	err := (ContractValidator{}).ValidateRecord(context.Background(), record)
	if !IsPermanent(err) {
		t.Fatalf("expected permanent UTF-8 rejection, got %v", err)
	}
}

func TestContractValidatorRejectsInvalidRecords(t *testing.T) {
	cases := map[string]func(*kgo.Record){
		"invalid UTF-8 key": func(r *kgo.Record) { r.Key = []byte("tenant-a:\xfe") },
		"invalid UTF-8 tenant header": func(r *kgo.Record) {
			testevent.SetHeader(r, "observa_tenant_id", []byte("tenant-\xff"))
		},
		"invalid UTF-8 evidence header": func(r *kgo.Record) {
			testevent.SetHeader(r, "observa_evidence_key", []byte("key-\xff"))
		},
		"missing tenant header": func(r *kgo.Record) { testevent.RemoveHeader(r, "observa_tenant_id") },
		"blank source header":   func(r *kgo.Record) { testevent.SetHeader(r, "observa_source_id", []byte("  ")) },
		"unsupported contract":  func(r *kgo.Record) { testevent.SetHeader(r, "observa_contract_version", []byte("2")) },
		"invalid received-at":   func(r *kgo.Record) { testevent.SetHeader(r, "observa_received_at", []byte("yesterday")) },
		"key/tenant mismatch":   func(r *kgo.Record) { r.Key = []byte("tenant-b:source-1") },
		"invalid CloudEvent":    func(r *kgo.Record) { r.Value = []byte(`{"specversion":"0.3"}`) },
		"duplicate Observa header": func(r *kgo.Record) {
			r.Headers = append(r.Headers, kgo.RecordHeader{Key: "observa_tenant_id", Value: []byte("tenant-b")})
		},
	}

	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			record := testevent.Record(0, 1, testevent.Options{})
			mutate(record)

			err := (ContractValidator{}).ValidateRecord(context.Background(), record)
			if !IsPermanent(err) {
				t.Fatalf("expected permanent error, got %v", err)
			}
		})
	}
}

func TestContractValidatorIsNeverDurable(t *testing.T) {
	if (ContractValidator{}).Durable() {
		t.Fatal("validation alone must not authorize offset commits")
	}
}
