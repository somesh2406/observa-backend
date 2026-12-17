// Package clickhousestore writes normalized Observa events to ClickHouse over HTTP.
package clickhousestore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/observa-platform/observa/libs/eventcontract"
	"github.com/observa-platform/observa/services/processing-consumer/internal/icebergstore"
	"github.com/twmb/franz-go/pkg/kgo"
)

var identifierPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// ErrInvalidRecord marks a deterministic, record-specific error: the record
// cannot be represented in the normalized ClickHouse table, so retrying the
// same record cannot succeed.
var ErrInvalidRecord = errors.New("invalid record for ClickHouse normalized table")

// Supported range of the DateTime64(9, 'UTC') columns event_time and
// received_at, as documented by ClickHouse: the lower bound is
// 1900-01-01 00:00:00 and, with nanosecond precision, the upper bound is
// 2262-04-11 23:47:16 UTC. Values outside it are rejected, never clamped.
var (
	minDateTime64 = time.Date(1900, time.January, 1, 0, 0, 0, 0, time.UTC)
	maxDateTime64 = time.Date(2262, time.April, 11, 23, 47, 16, 0, time.UTC)
)

const (
	defaultRequestTimeout  = 10 * time.Second
	defaultMaxBatchRows    = 1000
	maxBatchRows           = 100000
	maxDiscardResponseBody = 64 * 1024

	headerTenantID        = "observa_tenant_id"
	headerSourceID        = "observa_source_id"
	headerIngestionID     = "observa_ingestion_id"
	headerReceivedAt      = "observa_received_at"
	headerContractVersion = "observa_contract_version"

	headerEvidenceBucket    = "observa_evidence_bucket"
	headerEvidenceKey       = "observa_evidence_key"
	headerEvidenceVersionID = "observa_evidence_version_id"
	headerEvidenceSHA256    = "observa_evidence_sha256"
	headerEvidenceSize      = "observa_evidence_size"
)

var requiredMetadataHeaders = []string{
	headerTenantID,
	headerSourceID,
	headerIngestionID,
	headerReceivedAt,
	headerContractVersion,
}

var evidenceMetadataHeaders = []string{
	headerEvidenceBucket,
	headerEvidenceKey,
	headerEvidenceVersionID,
	headerEvidenceSHA256,
	headerEvidenceSize,
}

// Config contains the ClickHouse connection and batch settings.
//
// The database and table must already exist. Schema creation and migration
// belong to deployment tooling, not this runtime writer.
type Config struct {
	// AutoCreate is retained temporarily for compatibility with existing
	// build.go configuration. It is deprecated and intentionally ignored.
	// The writer never creates or modifies ClickHouse schema.
	AutoCreate bool

	Endpoint       string
	Database       string
	Table          string
	Username       string
	Password       string
	RequestTimeout time.Duration
	MaxBatchRows   int
}

// EventRecord is retained as a package-level representation of a Kafka
// record and its decoded CloudEvent.
type EventRecord struct {
	Record *kgo.Record
	Event  eventcontract.Event
}

type row struct {
	TenantID              string  `json:"tenant_id"`
	SourceID              string  `json:"source_id"`
	IngestionID           string  `json:"ingestion_id"`
	EventID               string  `json:"event_id"`
	EventSource           string  `json:"event_source"`
	EventType             string  `json:"event_type"`
	EventName             string  `json:"event_name"`
	EventSubject          string  `json:"event_subject"`
	Outcome               string  `json:"outcome"`
	UserID                string  `json:"user_id"`
	BusinessApplicationID string  `json:"business_application_id"`
	SessionID             string  `json:"session_id"`
	RequestID             string  `json:"request_id"`
	TraceID               string  `json:"trace_id"`
	SpanID                string  `json:"span_id"`
	EventTime             string  `json:"event_time"`
	ReceivedAt            string  `json:"received_at"`
	KafkaTopic            string  `json:"kafka_topic"`
	KafkaPartition        int32   `json:"kafka_partition"`
	KafkaOffset           int64   `json:"kafka_offset"`
	KafkaKey              string  `json:"kafka_key"`
	EventJSON             string  `json:"event_json"`
	DedupKey              string  `json:"dedup_key"`
	ContractVersion       string  `json:"contract_version"`
	RawEvidenceBucket     *string `json:"raw_evidence_bucket"`
	RawEvidenceKey        *string `json:"raw_evidence_key"`
	RawEvidenceVersionID  *string `json:"raw_evidence_version_id"`
	RawEvidenceSHA256     *string `json:"raw_evidence_sha256"`
	RawEvidenceSize       *int64  `json:"raw_evidence_size"`
	Version               uint64  `json:"version"`
}

type Writer struct {
	cfg    Config
	client *http.Client
	url    *url.URL
}

// HTTPError represents a non-successful ClickHouse HTTP response.
// The response body is deliberately excluded because it can contain
// query details or data that should not be written into application logs.
type HTTPError struct {
	StatusCode int
}

func (e *HTTPError) Error() string {
	if e == nil {
		return "ClickHouse HTTP request failed"
	}

	return fmt.Sprintf("ClickHouse returned HTTP %d", e.StatusCode)
}

// Fatal reports whether retrying the request without an operator or
// configuration change is unlikely to help.
func (e *HTTPError) Fatal() bool {
	if e == nil {
		return false
	}

	switch e.StatusCode {
	// These statuses may recover without a configuration change.
	case http.StatusRequestTimeout,
		http.StatusTooEarly,
		http.StatusTooManyRequests:
		return false
	}

	// Other 3xx and 4xx responses are treated as non-retryable and stop
	// processing without committing offsets. This includes 400: the
	// status alone cannot distinguish bad row data from an incompatible
	// table schema or invalid insert settings, and treating a schema
	// problem as a record error would route healthy records to the DLQ.
	// Record-level data problems are rejected before any sink write by
	// ValidateRecord, which checks every constraint the table imposes.
	// 5xx responses remain retryable.
	return e.StatusCode >= 300 && e.StatusCode < 500
}

func NewWriter(ctx context.Context, cfg Config) (*Writer, error) {
	if ctx == nil {
		return nil, errors.New("ClickHouse writer context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("ClickHouse writer initialization cancelled: %w", err)
	}

	if strings.TrimSpace(cfg.Endpoint) == "" ||
		strings.TrimSpace(cfg.Database) == "" ||
		strings.TrimSpace(cfg.Table) == "" {
		return nil, errors.New("ClickHouse endpoint, database, and table are required")
	}

	cfg.Database = strings.TrimSpace(cfg.Database)
	cfg.Table = strings.TrimSpace(cfg.Table)

	if !identifierPattern.MatchString(cfg.Database) ||
		!identifierPattern.MatchString(cfg.Table) {
		return nil, errors.New("ClickHouse database and table must be simple SQL identifiers")
	}

	parsed, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
	if err != nil {
		return nil, fmt.Errorf("parse ClickHouse endpoint: %w", err)
	}

	if (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.Host == "" ||
		parsed.Hostname() == "" {
		return nil, errors.New("ClickHouse endpoint must be an absolute http or https URL")
	}

	if parsed.RawQuery != "" ||
		parsed.ForceQuery ||
		parsed.Fragment != "" ||
		parsed.User != nil {
		return nil, errors.New(
			"ClickHouse endpoint must not contain credentials, query parameters, or a fragment",
		)
	}

	if cfg.RequestTimeout < 0 {
		return nil, errors.New("ClickHouse request timeout cannot be negative")
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = defaultRequestTimeout
	}

	if cfg.MaxBatchRows < 0 {
		return nil, errors.New("ClickHouse maximum batch rows cannot be negative")
	}
	if cfg.MaxBatchRows == 0 {
		cfg.MaxBatchRows = defaultMaxBatchRows
	}
	if cfg.MaxBatchRows > maxBatchRows {
		return nil, fmt.Errorf(
			"ClickHouse maximum batch rows cannot exceed %d",
			maxBatchRows,
		)
	}

	transport, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("unexpected default HTTP transport implementation")
	}

	transport = transport.Clone()
	transport.MaxIdleConns = 32
	transport.MaxIdleConnsPerHost = 16
	transport.MaxConnsPerHost = 32
	transport.IdleConnTimeout = 90 * time.Second

	client := &http.Client{
		Timeout:   cfg.RequestTimeout,
		Transport: transport,
	}

	writer := &Writer{
		cfg:    cfg,
		client: client,
		url:    parsed,
	}

	// The schema is provisioned by deployment tooling.
	// Startup only verifies that the configured table is accessible.
	if err := writer.Ready(ctx); err != nil {
		client.CloseIdleConnections()
		return nil, fmt.Errorf("verify pre-provisioned ClickHouse table: %w", err)
	}

	return writer, nil
}

// Ready verifies that the configured ClickHouse table is accessible.
func (w *Writer) Ready(ctx context.Context) error {
	if w == nil {
		return errors.New("ClickHouse writer is nil")
	}
	if ctx == nil {
		return errors.New("ClickHouse readiness context is nil")
	}
	if w.client == nil || w.url == nil {
		return errors.New("ClickHouse writer is not initialized")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	statement := "SELECT 1 FROM " +
		w.cfg.Database + "." + w.cfg.Table +
		" LIMIT 0"

	return w.query(ctx, statement, "")
}

// Close releases idle HTTP connections.
//
// The application must stop and drain processing before closing the writer.
func (w *Writer) Close() error {
	if w == nil || w.client == nil {
		return nil
	}

	w.client.CloseIdleConnections()
	return nil
}

// WriteBatch normalizes and inserts a batch of events.
//
// Insert deduplication tokens are a best-effort optimization within
// ClickHouse's configured deduplication window. They do not provide
// exactly-once delivery. ReplacingMergeTree and query-time deduplication
// must handle replays beyond that window and changes in batch boundaries.
func (w *Writer) WriteBatch(
	ctx context.Context,
	records []icebergstore.EventRecord,
) error {
	if w == nil {
		return errors.New("ClickHouse writer is nil")
	}
	if ctx == nil {
		return errors.New("ClickHouse write context is nil")
	}
	if w.client == nil || w.url == nil {
		return errors.New("ClickHouse writer is not initialized")
	}
	if w.cfg.MaxBatchRows <= 0 {
		return errors.New("ClickHouse maximum batch rows must be positive")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(records) == 0 {
		return nil
	}

	// Normalize the complete input before issuing any insert. This avoids
	// discovering a malformed later record after earlier chunks were written.
	rows := make([]row, 0, len(records))

	for index, item := range records {
		if err := ctx.Err(); err != nil {
			return err
		}

		if item.Record == nil {
			return fmt.Errorf("ClickHouse batch contains nil Kafka record at index %d", index)
		}

		normalized, err := normalizeRecord(item.Record, item.Event)
		if err != nil {
			return fmt.Errorf(
				"normalize ClickHouse event %s[%d]@%d: %w",
				item.Record.Topic,
				item.Record.Partition,
				item.Record.Offset,
				err,
			)
		}

		rows = append(rows, normalized)
	}

	for start := 0; start < len(rows); start += w.cfg.MaxBatchRows {
		if err := ctx.Err(); err != nil {
			return err
		}

		end := start + w.cfg.MaxBatchRows
		if end > len(rows) {
			end = len(rows)
		}

		token, err := insertDeduplicationToken(records[start:end])
		if err != nil {
			return fmt.Errorf("build ClickHouse insert deduplication token: %w", err)
		}

		var body bytes.Buffer
		encoder := json.NewEncoder(&body)

		for _, item := range rows[start:end] {
			if err := encoder.Encode(item); err != nil {
				return fmt.Errorf("encode ClickHouse JSONEachRow batch: %w", err)
			}
		}

		statement := "INSERT INTO " +
			w.cfg.Database + "." + w.cfg.Table +
			" FORMAT JSONEachRow"

		if err := w.query(ctx, statement, token, &body); err != nil {
			return fmt.Errorf(
				"insert ClickHouse batch rows %d-%d: %w",
				start,
				end-1,
				err,
			)
		}
	}

	return nil
}

// insertDeduplicationToken creates a deterministic token from the Kafka
// coordinates in a chunk. A retry with identical chunk boundaries produces
// the same token. A different chunk boundary produces a different token.
func insertDeduplicationToken(records []icebergstore.EventRecord) (string, error) {
	if len(records) == 0 {
		return "", errors.New("cannot create token for an empty batch")
	}

	var material strings.Builder

	for index, item := range records {
		if item.Record == nil {
			return "", fmt.Errorf("nil Kafka record at index %d", index)
		}

		record := item.Record

		fmt.Fprintf(
			&material,
			"%d:%s:%d:%d;",
			len(record.Topic),
			record.Topic,
			record.Partition,
			record.Offset,
		)
	}

	digest := sha256.Sum256([]byte(material.String()))
	return hex.EncodeToString(digest[:]), nil
}

// ValidateRecord reports whether record and event can be written to the
// normalized ClickHouse table. It performs exactly the normalization that
// WriteBatch performs, so callers can reject a record before any sink is
// written. Errors wrap ErrInvalidRecord.
func ValidateRecord(record *kgo.Record, event eventcontract.Event) error {
	_, err := normalizeRecord(record, event)
	return err
}

// normalizeRecord wraps normalize failures as record-specific errors.
func normalizeRecord(record *kgo.Record, event eventcontract.Event) (row, error) {
	normalized, err := normalize(record, event)
	if err != nil {
		return row{}, fmt.Errorf("%w: %w", ErrInvalidRecord, err)
	}

	return normalized, nil
}

func normalize(record *kgo.Record, event eventcontract.Event) (row, error) {
	if record == nil {
		return row{}, errors.New("Kafka record is nil")
	}

	if record.Topic == "" {
		return row{}, errors.New("Kafka record topic is empty")
	}

	// Rows are sent as JSONEachRow. encoding/json replaces invalid UTF-8
	// with U+FFFD, which would silently store text that differs from the
	// source record. Reject instead of altering.
	if !utf8.Valid(record.Value) {
		return row{}, errors.New("event payload is not valid UTF-8")
	}

	if !utf8.Valid(record.Key) {
		return row{}, errors.New("Kafka key is not valid UTF-8")
	}

	metadata := make(map[string]string, len(record.Headers))
	seenObservaHeaders := make(map[string]struct{}, len(record.Headers))

	for _, header := range record.Headers {
		if isObservaHeader(header.Key) {
			if _, exists := seenObservaHeaders[header.Key]; exists {
				return row{}, fmt.Errorf("duplicate Observa Kafka header %q", header.Key)
			}

			if !utf8.Valid(header.Value) {
				return row{}, fmt.Errorf("Kafka header %q is not valid UTF-8", header.Key)
			}

			seenObservaHeaders[header.Key] = struct{}{}
		}

		// Duplicate unrelated Kafka headers are permitted.
		// For Observa-owned headers, duplicates were rejected above.
		metadata[header.Key] = string(header.Value)
	}

	for _, key := range requiredMetadataHeaders {
		if strings.TrimSpace(metadata[key]) == "" {
			return row{}, fmt.Errorf("required Kafka header %q is missing or blank", key)
		}
	}

	// Trim metadata values after checking for duplicates.
	for _, key := range requiredMetadataHeaders {
		metadata[key] = strings.TrimSpace(metadata[key])
	}

	eventTime, err := time.Parse(time.RFC3339Nano, event.Time)
	if err != nil {
		return row{}, fmt.Errorf("invalid CloudEvent time: %w", err)
	}

	receivedAt, err := time.Parse(time.RFC3339Nano, metadata[headerReceivedAt])
	if err != nil {
		return row{}, fmt.Errorf("invalid received-at header: %w", err)
	}

	if err := checkDateTime64Range("CloudEvent time", eventTime); err != nil {
		return row{}, err
	}

	if err := checkDateTime64Range("received-at header", receivedAt); err != nil {
		return row{}, err
	}

	// The ClickHouse version column is UInt64 and is derived from UnixNano.
	// Reject pre-epoch timestamps rather than converting a negative value
	// into a very large unsigned integer.
	receivedAtUnixNano := receivedAt.UnixNano()
	if receivedAtUnixNano < 0 {
		return row{}, errors.New("received-at timestamp cannot be before the Unix epoch")
	}

	if event.ID == "" {
		return row{}, errors.New("CloudEvent ID is empty")
	}
	if event.Source == "" {
		return row{}, errors.New("CloudEvent source is empty")
	}

	evBucket, evKey, evVersion, evSHA, evSize, err :=
		evidenceHeaders(metadata, record.Value)
	if err != nil {
		return row{}, err
	}

	contextData := event.Data.Context

	contextValue := func(value *string) string {
		if value == nil {
			return ""
		}
		return *value
	}

	subject := ""
	if event.Subject != nil {
		subject = *event.Subject
	}

	// Logical identity is scoped to tenant and source. It deliberately does
	// not use Kafka coordinates, because a replay may have different delivery
	// coordinates while representing the same logical event.
	material := metadata[headerTenantID] +
		"\x00" +
		metadata[headerSourceID] +
		"\x00" +
		event.Source +
		"\x00" +
		event.ID

	digest := sha256.Sum256([]byte(material))

	var (
		userID                *string
		businessApplicationID *string
		sessionID             *string
		requestID             *string
		traceID               *string
		spanID                *string
	)

	if contextData != nil {
		userID = contextData.UserID
		businessApplicationID = contextData.BusinessApplicationID
		sessionID = contextData.SessionID
		requestID = contextData.RequestID
		traceID = contextData.TraceID
		spanID = contextData.SpanID
	}

	return row{
		TenantID:              metadata[headerTenantID],
		SourceID:              metadata[headerSourceID],
		IngestionID:           metadata[headerIngestionID],
		EventID:               event.ID,
		EventSource:           event.Source,
		EventType:             event.Type,
		EventName:             event.Data.EventName,
		EventSubject:          subject,
		Outcome:               contextValue(event.Data.Outcome),
		UserID:                contextValue(userID),
		BusinessApplicationID: contextValue(businessApplicationID),
		SessionID:             contextValue(sessionID),
		RequestID:             contextValue(requestID),
		TraceID:               contextValue(traceID),
		SpanID:                contextValue(spanID),
		EventTime:             eventTime.UTC().Format("2006-01-02 15:04:05.000000000"),
		ReceivedAt:            receivedAt.UTC().Format("2006-01-02 15:04:05.000000000"),
		KafkaTopic:            record.Topic,
		KafkaPartition:        record.Partition,
		KafkaOffset:           record.Offset,
		KafkaKey:              string(record.Key),
		EventJSON:             string(record.Value),
		DedupKey:              hex.EncodeToString(digest[:]),
		ContractVersion:       metadata[headerContractVersion],
		RawEvidenceBucket:     evBucket,
		RawEvidenceKey:        evKey,
		RawEvidenceVersionID:  evVersion,
		RawEvidenceSHA256:     evSHA,
		RawEvidenceSize:       evSize,
		Version:               uint64(receivedAtUnixNano),
	}, nil
}

// checkDateTime64Range rejects timestamps that the DateTime64(9, 'UTC')
// columns cannot store.
func checkDateTime64Range(field string, value time.Time) error {
	if value.Before(minDateTime64) || value.After(maxDateTime64) {
		return fmt.Errorf(
			"%s %s is outside the supported ClickHouse DateTime64(9) range [%s, %s]",
			field,
			value.UTC().Format(time.RFC3339Nano),
			minDateTime64.Format(time.RFC3339),
			maxDateTime64.Format(time.RFC3339),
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
		headerEvidenceBucket,
		headerEvidenceKey,
		headerEvidenceVersionID,
		headerEvidenceSHA256,
		headerEvidenceSize:
		return true
	default:
		return false
	}
}

func evidenceHeaders(
	metadata map[string]string,
	body []byte,
) (*string, *string, *string, *string, *int64, error) {
	present := 0

	for _, key := range evidenceMetadataHeaders {
		if _, exists := metadata[key]; exists {
			present++
		}
	}

	if present == 0 {
		return nil, nil, nil, nil, nil, nil
	}

	if present != len(evidenceMetadataHeaders) {
		return nil, nil, nil, nil, nil,
			errors.New("partial raw-evidence reference: all evidence headers are required")
	}

	values := make([]string, len(evidenceMetadataHeaders))

	for index, key := range evidenceMetadataHeaders {
		value := strings.TrimSpace(metadata[key])
		if value == "" {
			return nil, nil, nil, nil, nil,
				fmt.Errorf("raw-evidence header %q is blank", key)
		}

		values[index] = value
	}

	digest, err := hex.DecodeString(values[3])
	if err != nil || len(digest) != sha256.Size {
		return nil, nil, nil, nil, nil,
			errors.New("invalid raw-evidence SHA-256")
	}

	size, err := strconv.ParseInt(values[4], 10, 64)
	if err != nil || size <= 0 {
		return nil, nil, nil, nil, nil,
			errors.New("invalid raw-evidence size")
	}

	if size != int64(len(body)) {
		return nil, nil, nil, nil, nil,
			errors.New("raw-evidence size does not match Kafka value")
	}

	actual := sha256.Sum256(body)
	if !bytes.Equal(actual[:], digest) {
		return nil, nil, nil, nil, nil,
			errors.New("raw-evidence SHA-256 does not match Kafka value")
	}

	// Store a canonical lowercase hexadecimal digest.
	canonicalDigest := hex.EncodeToString(digest)

	return &values[0],
		&values[1],
		&values[2],
		&canonicalDigest,
		&size,
		nil
}

func (w *Writer) query(
	ctx context.Context,
	statement string,
	dedupToken string,
	body ...*bytes.Buffer,
) error {
	if w == nil {
		return errors.New("ClickHouse writer is nil")
	}
	if ctx == nil {
		return errors.New("ClickHouse query context is nil")
	}
	if w.client == nil || w.url == nil {
		return errors.New("ClickHouse writer is not initialized")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(body) > 1 {
		return errors.New("ClickHouse query accepts at most one request body")
	}

	target := *w.url
	target.Path = strings.TrimRight(target.Path, "/") + "/"
	target.RawPath = ""

	params := target.Query()
	params.Set("query", statement)

	if dedupToken != "" {
		params.Set("insert_deduplication_token", dedupToken)
	}

	target.RawQuery = params.Encode()

	var requestBody io.Reader

	if len(body) == 1 && body[0] != nil {
		requestBody = body[0]
	}

	request, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		target.String(),
		requestBody,
	)
	if err != nil {
		return fmt.Errorf("create ClickHouse HTTP request: %w", err)
	}

	request.Header.Set("Content-Type", "text/plain; charset=utf-8")

	if w.cfg.Username != "" {
		request.SetBasicAuth(w.cfg.Username, w.cfg.Password)
	}

	response, err := w.client.Do(request)
	if err != nil {
		return fmt.Errorf("ClickHouse HTTP request: %w", err)
	}
	defer response.Body.Close()

	if response.StatusCode < http.StatusOK ||
		response.StatusCode >= http.StatusMultipleChoices {
		// Do not include the server response body in the returned error.
		// It may contain sensitive query or event details.
		_, _ = io.Copy(
			io.Discard,
			io.LimitReader(response.Body, maxDiscardResponseBody),
		)

		return &HTTPError{
			StatusCode: response.StatusCode,
		}
	}

	// Drain a bounded amount of the response to improve connection reuse.
	// ClickHouse insert responses should normally be small or empty.
	if _, err := io.Copy(
		io.Discard,
		io.LimitReader(response.Body, maxDiscardResponseBody),
	); err != nil {
		return fmt.Errorf("read ClickHouse response: %w", err)
	}

	return nil
}
