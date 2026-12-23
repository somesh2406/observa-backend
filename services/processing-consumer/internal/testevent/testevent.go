// Package testevent builds Kafka records that satisfy the Observa event
// contract and the trusted ingestion metadata. It is imported only by tests.
package testevent

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"time"

	"github.com/observa-platform/observa/libs/eventcontract"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	Topic       = "observa.events.v1"
	TenantID    = "tenant-a"
	SourceID    = "source-1"
	IngestionID = "ingestion-1"
	ReceivedAt  = "2026-12-01T10:00:01.123456789Z"
	EventTime   = "2026-12-01T10:00:00Z"
	EventSource = "https://app.example.com/checkout"
)

// Options customises a record. Zero values select valid defaults.
type Options struct {
	EventID    string
	EventTime  string
	ReceivedAt string
	// Payload, when non-nil, replaces the generated JSON value verbatim.
	Payload []byte
	// Evidence adds a complete, matching raw-evidence reference.
	Evidence bool
}

// Payload returns a contract-valid CloudEvent JSON document.
func Payload(eventID, eventTime string) []byte {
	if eventID == "" {
		eventID = "evt-1"
	}
	if eventTime == "" {
		eventTime = EventTime
	}

	raw, err := json.Marshal(map[string]any{
		"specversion":     eventcontract.CloudEventsSpecVersion,
		"id":              eventID,
		"source":          EventSource,
		"type":            "com.observa.user_action",
		"time":            eventTime,
		"datacontenttype": eventcontract.JSONContentType,
		"dataschema":      eventcontract.EventDataSchema,
		"data": map[string]any{
			"event_name": "checkout.completed",
			"outcome":    "succeeded",
		},
	})
	if err != nil {
		panic(err)
	}

	return raw
}

// Record returns a valid record at partition/offset of Topic.
func Record(partition int32, offset int64, opts Options) *kgo.Record {
	value := opts.Payload
	if value == nil {
		value = Payload(opts.EventID, opts.EventTime)
	}

	receivedAt := opts.ReceivedAt
	if receivedAt == "" {
		receivedAt = ReceivedAt
	}

	record := &kgo.Record{
		Topic:     Topic,
		Partition: partition,
		Offset:    offset,
		Key:       []byte(TenantID + ":" + SourceID),
		Value:     value,
		Timestamp: time.Date(2026, 12, 1, 10, 0, 2, 0, time.UTC),
		Headers: []kgo.RecordHeader{
			{Key: "observa_tenant_id", Value: []byte(TenantID)},
			{Key: "observa_source_id", Value: []byte(SourceID)},
			{Key: "observa_ingestion_id", Value: []byte(IngestionID)},
			{Key: "observa_received_at", Value: []byte(receivedAt)},
			{Key: "observa_contract_version", Value: []byte("1")},
		},
	}

	if opts.Evidence {
		digest := sha256.Sum256(value)
		record.Headers = append(record.Headers,
			kgo.RecordHeader{Key: "observa_evidence_bucket", Value: []byte("raw-evidence")},
			kgo.RecordHeader{Key: "observa_evidence_key", Value: []byte("tenant-a/source-1/" + strconv.FormatInt(offset, 10))},
			kgo.RecordHeader{Key: "observa_evidence_version_id", Value: []byte("v1")},
			kgo.RecordHeader{Key: "observa_evidence_sha256", Value: []byte(hex.EncodeToString(digest[:]))},
			kgo.RecordHeader{Key: "observa_evidence_size", Value: []byte(strconv.Itoa(len(value)))},
		)
	}

	return record
}

// Header returns the first value of the named header, or nil.
func Header(record *kgo.Record, key string) []byte {
	for _, header := range record.Headers {
		if header.Key == key {
			return header.Value
		}
	}

	return nil
}

// SetHeader replaces (or appends) the named header.
func SetHeader(record *kgo.Record, key string, value []byte) {
	for i, header := range record.Headers {
		if header.Key == key {
			record.Headers[i].Value = value
			return
		}
	}

	record.Headers = append(record.Headers, kgo.RecordHeader{Key: key, Value: value})
}

// RemoveHeader deletes every header with the given key.
func RemoveHeader(record *kgo.Record, key string) {
	kept := record.Headers[:0]
	for _, header := range record.Headers {
		if header.Key != key {
			kept = append(kept, header)
		}
	}
	record.Headers = kept
}

// Fetches wraps records in a single-topic kgo.Fetches value, one
// partition per element of partitions, as PollFetches would return them.
func Fetches(partitions ...[]*kgo.Record) kgo.Fetches {
	topic := kgo.FetchTopic{Topic: Topic}

	for _, records := range partitions {
		if len(records) == 0 {
			continue
		}
		topic.Partitions = append(topic.Partitions, kgo.FetchPartition{
			Partition: records[0].Partition,
			Records:   records,
		})
	}

	return kgo.Fetches{{Topics: []kgo.FetchTopic{topic}}}
}
