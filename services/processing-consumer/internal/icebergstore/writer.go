// Package icebergstore persists validated Observa events as immutable Iceberg rows.
package icebergstore

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	_ "github.com/apache/iceberg-go/io/gocloud/s3"
	"github.com/apache/iceberg-go/table"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/observa-platform/observa/libs/eventcontract"
	"github.com/twmb/franz-go/pkg/kgo"
)

const checkpointPrefix = "observa.kafka.checkpoint."

var ErrInvalidEvidenceReference = errors.New("invalid raw evidence reference")

// ErrInvalidRecord marks a deterministic, record-specific error: retrying the
// same record cannot succeed.
var ErrInvalidRecord = errors.New("invalid Kafka record for Iceberg persistence")

// fatalError marks a failure that retrying cannot resolve without an operator
// or configuration change. It satisfies the consumer's FatalError contract
// (Fatal() bool) without this package depending on the consumer package.
type fatalError struct {
	err error
}

func (e *fatalError) Error() string { return e.err.Error() }

func (e *fatalError) Unwrap() error { return e.err }

func (e *fatalError) Fatal() bool { return true }

// fatalObjectStorageCodes are S3 error codes that report an authentication,
// authorization or bucket configuration problem. Retrying the same request
// cannot succeed without an operator or configuration change.
var fatalObjectStorageCodes = map[string]struct{}{
	"AccessDenied":                 {},
	"AllAccessDisabled":            {},
	"InvalidAccessKeyId":           {},
	"SignatureDoesNotMatch":        {},
	"AuthorizationHeaderMalformed": {},
	"NoSuchBucket":                 {},
	"InvalidBucketName":            {},
}

// classifyIcebergError marks failures that retrying cannot resolve as fatal:
//
//   - catalog (Polaris) responses for authentication, authorization or a
//     missing table/namespace;
//   - object storage (S3) authentication, authorization and bucket
//     configuration errors, identified from the AWS SDK's structured errors
//     that iceberg-go and gocloud preserve in the error chain;
//   - TLS certificate verification failures.
//
// Everything else stays retryable, including network errors, timeouts, 5xx
// and throttling responses, commit conflicts, NoSuchKey, expired vended
// session tokens (a retry reloads the table, which re-vends credentials) and
// OAuth token-endpoint failures, which iceberg-go reports identically for
// network errors and rejected credentials.
func classifyIcebergError(err error) error {
	if err == nil {
		return nil
	}

	if errors.Is(err, rest.ErrUnauthorized) ||
		errors.Is(err, rest.ErrForbidden) ||
		errors.Is(err, catalog.ErrNoSuchTable) ||
		errors.Is(err, catalog.ErrNoSuchNamespace) {
		return &fatalError{err: err}
	}

	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		if _, fatal := fatalObjectStorageCodes[apiErr.ErrorCode()]; fatal {
			return &fatalError{err: err}
		}
	}

	// Some S3 responses carry no error body (for example HEAD requests);
	// only the HTTP status identifies the failure.
	var responseErr *smithyhttp.ResponseError
	if errors.As(err, &responseErr) && responseErr.Response != nil {
		switch responseErr.HTTPStatusCode() {
		case http.StatusUnauthorized, http.StatusForbidden:
			return &fatalError{err: err}
		}
	}

	var certErr *tls.CertificateVerificationError
	if errors.As(err, &certErr) {
		return &fatalError{err: err}
	}

	return err
}

type Config struct {
	CatalogURI   string
	CatalogName  string
	Warehouse    string
	Namespace    string
	Table        string
	ClientID     string
	ClientSecret string
	S3Bucket     string
}

type EventRecord struct {
	Record *kgo.Record
	Event  eventcontract.Event
}

type eventRow struct {
	tenantID, sourceID, ingestionID  string
	eventID, eventSource, eventType  string
	eventName, eventTime, receivedAt string
	contractVersion                  string

	rawEvidenceBucket    string
	rawEvidenceKey       string
	rawEvidenceVersionID string
	rawEvidenceSHA256    string
	rawEvidenceSize      int64

	topic     string
	partition int32
	offset    int64

	key, raw, dedupKey string
}

type Writer struct {
	catalog catalog.Catalog
	ident   table.Identifier

	mu       sync.Mutex
	closed   bool
	closeErr error
}

// NewWriter initializes the Polaris REST catalog and ensures the configured
// namespace and event table exist.
//
// Namespace/table creation and evidence-column evolution are bootstrap
// operations. In a tightly controlled production deployment, these operations
// should eventually move to a separate schema-provisioning job.
func NewWriter(ctx context.Context, cfg Config) (*Writer, error) {
	if ctx == nil {
		return nil, errors.New("Iceberg initialization context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("Iceberg initialization cancelled: %w", err)
	}

	required := []struct {
		name  string
		value string
	}{
		{"catalog_uri", cfg.CatalogURI},
		{"catalog_name", cfg.CatalogName},
		{"warehouse", cfg.Warehouse},
		{"namespace", cfg.Namespace},
		{"table", cfg.Table},
		{"client_id", cfg.ClientID},
		{"client_secret", cfg.ClientSecret},
		{"s3_bucket", cfg.S3Bucket},
	}

	for _, item := range required {
		if strings.TrimSpace(item.value) == "" {
			return nil, fmt.Errorf("Iceberg %s is required", item.name)
		}
	}

	cfg.CatalogURI = strings.TrimSpace(cfg.CatalogURI)
	cfg.CatalogName = strings.TrimSpace(cfg.CatalogName)
	cfg.Warehouse = strings.TrimSpace(cfg.Warehouse)
	cfg.Namespace = strings.TrimSpace(cfg.Namespace)
	cfg.Table = strings.TrimSpace(cfg.Table)
	cfg.ClientID = strings.TrimSpace(cfg.ClientID)
	cfg.S3Bucket = strings.TrimSpace(cfg.S3Bucket)

	parsedURI, err := url.ParseRequestURI(cfg.CatalogURI)
	if err != nil || parsedURI.Host == "" ||
		(parsedURI.Scheme != "http" && parsedURI.Scheme != "https") {
		return nil, errors.New("Iceberg catalog URI must be a valid HTTP or HTTPS URL")
	}

	cat, err := rest.NewCatalog(
		ctx,
		cfg.CatalogName,
		cfg.CatalogURI,
		rest.WithCredential(cfg.ClientID+":"+cfg.ClientSecret),
		rest.WithWarehouseLocation(cfg.Warehouse),
		rest.WithHeaders(map[string]string{
			"Polaris-Realm":               "POLARIS",
			"X-Iceberg-Access-Delegation": "vended-credentials",
		}),
		rest.WithScope("PRINCIPAL_ROLE:ALL"),
	)
	if err != nil {
		return nil, fmt.Errorf("create Iceberg REST catalog client: %w", err)
	}

	initialized := false
	defer func() {
		if !initialized {
			_ = cat.Close()
		}
	}()

	namespaceIdent := table.Identifier{cfg.Namespace}
	ident := catalog.ToIdentifier(cfg.Namespace, cfg.Table)

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	namespaceExists, err := cat.CheckNamespaceExists(ctx, namespaceIdent)
	if err != nil {
		return nil, fmt.Errorf("check Iceberg namespace: %w", err)
	}

	if !namespaceExists {
		createErr := cat.CreateNamespace(
			ctx,
			namespaceIdent,
			iceberg.Properties{
				"owner": "observa-processing-consumer",
			},
		)

		if createErr != nil {
			// Another replica may have created the namespace concurrently.
			namespaceExists, checkErr := cat.CheckNamespaceExists(ctx, namespaceIdent)
			if checkErr != nil || !namespaceExists {
				return nil, fmt.Errorf("create Iceberg namespace: %w", createErr)
			}
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	tableExists, err := cat.CheckTableExists(ctx, ident)
	if err != nil {
		return nil, fmt.Errorf("check Iceberg table: %w", err)
	}

	if !tableExists {
		props := iceberg.Properties{
			table.PropertyFormatVersion:       "2",
			"write.format.default":            "parquet",
			"write.parquet.compression-codec": "zstd",
			"commit.retry.num-retries":        "4",
		}

		location := "s3://" + cfg.S3Bucket + "/" + cfg.Namespace + "/" + cfg.Table
		schema := eventSchema()

		partitionFieldID := 1000
		partitionSpec, err := iceberg.NewPartitionSpecOpts(
			iceberg.AddPartitionFieldBySourceID(
				15,
				"dedup_bucket",
				iceberg.BucketTransform{NumBuckets: 16},
				schema,
				&partitionFieldID,
			),
		)
		if err != nil {
			return nil, fmt.Errorf("build Iceberg dedup partition spec: %w", err)
		}

		if err := ctx.Err(); err != nil {
			return nil, err
		}

		_, createErr := cat.CreateTable(
			ctx,
			ident,
			schema,
			catalog.WithLocation(location),
			catalog.WithPartitionSpec(&partitionSpec),
			catalog.WithProperties(props),
		)

		if createErr != nil {
			// Another replica may have created the table concurrently.
			tableExists, checkErr := cat.CheckTableExists(ctx, ident)
			if checkErr != nil || !tableExists {
				return nil, fmt.Errorf("create Iceberg table: %w", createErr)
			}
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	tbl, err := cat.LoadTable(ctx, ident)
	if err != nil {
		return nil, fmt.Errorf("load Iceberg event table after initialization: %w", err)
	}

	tbl, err = ensureEvidenceColumns(ctx, tbl)
	if err != nil {
		return nil, fmt.Errorf("evolve Iceberg raw-evidence reference columns: %w", err)
	}

	if _, err := writerArrowSchema(tbl.Metadata().CurrentSchema()); err != nil {
		return nil, fmt.Errorf("validate Iceberg event table schema: %w", err)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	initialized = true

	return &Writer{
		catalog: cat,
		ident:   ident,
	}, nil
}

// Close prevents new operations and closes the catalog once.
//
// The mutex ensures that an active write or readiness check completes before
// the catalog is closed.
func (w *Writer) Close() error {
	if w == nil {
		return nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return w.closeErr
	}

	w.closed = true

	if w.catalog != nil {
		w.closeErr = w.catalog.Close()
	} else if closer, ok := any(w.catalog).(io.Closer); ok {
		w.closeErr = closer.Close()
	}

	return w.closeErr
}

// Ready verifies that the configured Iceberg table can be loaded.
func (w *Writer) Ready(ctx context.Context) error {
	if w == nil {
		return errors.New("Iceberg writer is nil")
	}
	if ctx == nil {
		return errors.New("Iceberg readiness context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return errors.New("Iceberg writer is closed")
	}
	if w.catalog == nil {
		return errors.New("Iceberg catalog is not initialized")
	}

	if _, err := w.catalog.LoadTable(ctx, w.ident); err != nil {
		return fmt.Errorf("load Iceberg event table for readiness: %w", err)
	}

	return nil
}

func eventSchema() *iceberg.Schema {
	return iceberg.NewSchema(
		0,
		iceberg.NestedField{ID: 1, Name: "tenant_id", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 2, Name: "source_id", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 3, Name: "ingestion_id", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 4, Name: "event_id", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 5, Name: "event_source", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 6, Name: "event_type", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 7, Name: "event_name", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 8, Name: "event_time", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 9, Name: "received_at", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 10, Name: "kafka_topic", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 11, Name: "kafka_partition", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 12, Name: "kafka_offset", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 13, Name: "kafka_key", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 14, Name: "event_json", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 15, Name: "dedup_key", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 16, Name: "contract_version", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 17, Name: "raw_evidence_bucket", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 18, Name: "raw_evidence_key", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 19, Name: "raw_evidence_version_id", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 20, Name: "raw_evidence_sha256", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 21, Name: "raw_evidence_size", Type: iceberg.PrimitiveTypes.Int64, Required: false},
	)
}

// Write appends one immutable event. The consumer normally uses WriteBatch.
func (w *Writer) Write(
	ctx context.Context,
	record *kgo.Record,
	event eventcontract.Event,
) error {
	return w.WriteBatch(ctx, []EventRecord{
		{
			Record: record,
			Event:  event,
		},
	})
}

// WriteBatch appends all new logical events from one Kafka batch in one
// Iceberg snapshot. Kafka offsets are committed by the consumer only after
// this method succeeds.
func (w *Writer) WriteBatch(ctx context.Context, records []EventRecord) error {
	if w == nil {
		return errors.New("Iceberg writer is nil")
	}
	if ctx == nil {
		return errors.New("Iceberg write context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(records) == 0 {
		return nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return errors.New("Iceberg writer is closed")
	}
	if w.catalog == nil {
		return errors.New("Iceberg catalog is not initialized")
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	tbl, err := w.catalog.LoadTable(ctx, w.ident)
	if err != nil {
		return fmt.Errorf("load Iceberg event table: %w", classifyIcebergError(err))
	}

	checkpointValues := iceberg.Properties{}

	if snapshot := tbl.CurrentSnapshot(); snapshot != nil && snapshot.Summary != nil {
		for key, value := range snapshot.Summary.Properties {
			if strings.HasPrefix(key, checkpointPrefix) {
				checkpointValues[key] = value
			}
		}
	}

	maxOffsets := make(map[string]int64)
	lastOffsets := make(map[string]int64)
	seenDedupKeys := make(map[string]struct{}, len(records))
	candidateKeys := make([]string, 0, len(records))
	rows := make([]eventRow, 0, len(records))

	for index, item := range records {
		if err := ctx.Err(); err != nil {
			return err
		}

		record := item.Record
		if record == nil {
			return fmt.Errorf("cannot persist nil Kafka record at batch index %d", index)
		}
		if strings.TrimSpace(record.Topic) == "" {
			return fmt.Errorf("Kafka record at batch index %d has an empty topic", index)
		}
		if record.Partition < 0 || record.Offset < 0 {
			return fmt.Errorf(
				"invalid Kafka coordinates at batch index %d: %s[%d]@%d",
				index,
				record.Topic,
				record.Partition,
				record.Offset,
			)
		}
		if strings.TrimSpace(item.Event.ID) == "" ||
			strings.TrimSpace(item.Event.Source) == "" {
			return fmt.Errorf(
				"%w: CloudEvent identity is incomplete at %s[%d]@%d",
				ErrInvalidRecord,
				record.Topic,
				record.Partition,
				record.Offset,
			)
		}

		checkpoint := checkpointKey(record.Topic, record.Partition)

		if previous, exists := lastOffsets[checkpoint]; exists &&
			record.Offset <= previous {
			return fmt.Errorf(
				"Kafka batch is not strictly ordered for %s[%d]: offset %d follows %d",
				record.Topic,
				record.Partition,
				record.Offset,
				previous,
			)
		}
		lastOffsets[checkpoint] = record.Offset

		// The checkpoint is not used to skip records. Kafka offsets are not a
		// stable identity across topic recreation, cluster failover or offset
		// resets, so skipping by offset could silently drop new events.
		// Replay safety comes from the dedup-key scan below.
		if current, exists := maxOffsets[checkpoint]; !exists || record.Offset > current {
			maxOffsets[checkpoint] = record.Offset
		}

		metadata, err := headers(record.Headers)
		if err != nil {
			return fmt.Errorf(
				"%w: read Kafka metadata for %s[%d]@%d: %w",
				ErrInvalidRecord,
				record.Topic,
				record.Partition,
				record.Offset,
				err,
			)
		}

		evidenceRef, err := parseEvidenceReference(metadata)
		if err != nil {
			return fmt.Errorf(
				"invalid raw evidence reference in Kafka record %s[%d]@%d: %w",
				record.Topic,
				record.Partition,
				record.Offset,
				err,
			)
		}

		if err := validateEvidenceReference(record.Value, evidenceRef); err != nil {
			return fmt.Errorf(
				"raw evidence does not match Kafka value in %s[%d]@%d: %w",
				record.Topic,
				record.Partition,
				record.Offset,
				err,
			)
		}

		dedupKey := eventDedupKey(
			metadata["observa_tenant_id"],
			metadata["observa_source_id"],
			item.Event.Source,
			item.Event.ID,
		)

		if _, exists := seenDedupKeys[dedupKey]; exists {
			continue
		}

		seenDedupKeys[dedupKey] = struct{}{}
		candidateKeys = append(candidateKeys, dedupKey)

		rows = append(rows, eventRow{
			tenantID:        metadata["observa_tenant_id"],
			sourceID:        metadata["observa_source_id"],
			ingestionID:     metadata["observa_ingestion_id"],
			eventID:         item.Event.ID,
			eventSource:     item.Event.Source,
			eventType:       item.Event.Type,
			eventName:       item.Event.Data.EventName,
			eventTime:       item.Event.Time,
			receivedAt:      metadata["observa_received_at"],
			contractVersion: metadata["observa_contract_version"],

			rawEvidenceBucket:    evidenceRef.Bucket,
			rawEvidenceKey:       evidenceRef.Key,
			rawEvidenceVersionID: evidenceRef.VersionID,
			rawEvidenceSHA256:    evidenceRef.SHA256,
			rawEvidenceSize:      evidenceRef.Size,

			topic:     record.Topic,
			partition: record.Partition,
			offset:    record.Offset,

			key:      string(record.Key),
			raw:      string(record.Value),
			dedupKey: dedupKey,
		})
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	existingKeys, err := w.existingEventKeys(ctx, tbl, candidateKeys)
	if err != nil {
		return fmt.Errorf(
			"check Iceberg event idempotency keys: %w",
			classifyIcebergError(err),
		)
	}

	newRows := rows[:0]
	for _, row := range rows {
		if _, exists := existingKeys[row.dedupKey]; !exists {
			newRows = append(newRows, row)
		}
	}
	rows = newRows

	// Every record was already checkpointed or was a logical duplicate.
	// No empty Iceberg snapshot is necessary.
	if len(rows) == 0 {
		return nil
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	arrowTable, err := makeArrowTable(rows, tbl.Metadata().CurrentSchema())
	if err != nil {
		// The live table schema is incompatible with this writer. Retrying
		// cannot help; an operator must reconcile the schema.
		return &fatalError{
			err: fmt.Errorf("build Arrow table for Iceberg append: %w", err),
		}
	}
	defer arrowTable.Release()

	// Checkpoint properties are informational: the highest offset appended
	// per topic/partition in the latest batch, plus values carried forward
	// for other partitions. They are never used to skip records.
	props := iceberg.Properties{}
	for key, value := range checkpointValues {
		props[key] = value
	}
	for key, offset := range maxOffsets {
		props[key] = strconv.FormatInt(offset, 10)
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if _, err := tbl.AppendTable(ctx, arrowTable, int64(len(rows)), props); err != nil {
		return fmt.Errorf(
			"append event batch to Iceberg: %w",
			classifyIcebergError(err),
		)
	}

	return nil
}

type rawEvidenceReference struct {
	Bucket    string
	Key       string
	VersionID string
	SHA256    string
	Size      int64
}

// parseEvidenceReference accepts legacy records with no evidence headers.
// If any evidence header is present, the complete reference is required.
func parseEvidenceReference(
	metadata map[string]string,
) (rawEvidenceReference, error) {
	keys := []string{
		"observa_evidence_bucket",
		"observa_evidence_key",
		"observa_evidence_version_id",
		"observa_evidence_sha256",
		"observa_evidence_size",
	}

	present := 0
	for _, key := range keys {
		if _, exists := metadata[key]; exists {
			present++
		}
	}

	if present == 0 {
		return rawEvidenceReference{}, nil
	}

	if present != len(keys) {
		return rawEvidenceReference{}, fmt.Errorf(
			"%w: all evidence headers must be supplied together",
			ErrInvalidEvidenceReference,
		)
	}

	values := make([]string, len(keys))
	for index, key := range keys {
		values[index] = strings.TrimSpace(metadata[key])
		if values[index] == "" {
			return rawEvidenceReference{}, fmt.Errorf(
				"%w: header %q is blank",
				ErrInvalidEvidenceReference,
				key,
			)
		}
	}

	digest, err := hex.DecodeString(values[3])
	if err != nil || len(digest) != sha256.Size {
		return rawEvidenceReference{}, fmt.Errorf(
			"%w: SHA-256 header must contain 64 hexadecimal characters",
			ErrInvalidEvidenceReference,
		)
	}

	size, err := strconv.ParseInt(values[4], 10, 64)
	if err != nil || size <= 0 {
		return rawEvidenceReference{}, fmt.Errorf(
			"%w: size header must be a positive integer",
			ErrInvalidEvidenceReference,
		)
	}

	return rawEvidenceReference{
		Bucket:    values[0],
		Key:       values[1],
		VersionID: values[2],
		SHA256:    strings.ToLower(values[3]),
		Size:      size,
	}, nil
}

func validateEvidenceReference(
	raw []byte,
	ref rawEvidenceReference,
) error {
	if ref.Bucket == "" {
		return nil
	}

	if int64(len(raw)) != ref.Size {
		return fmt.Errorf(
			"%w: size %d does not match Kafka value size %d",
			ErrInvalidEvidenceReference,
			ref.Size,
			len(raw),
		)
	}

	digest := sha256.Sum256(raw)
	if hex.EncodeToString(digest[:]) != ref.SHA256 {
		return fmt.Errorf(
			"%w: SHA-256 does not match Kafka value",
			ErrInvalidEvidenceReference,
		)
	}

	return nil
}

func ensureEvidenceColumns(
	ctx context.Context,
	tbl *table.Table,
) (*table.Table, error) {
	if ctx == nil {
		return nil, errors.New("schema evolution context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if tbl == nil {
		return nil, errors.New("Iceberg table is nil")
	}

	current := tbl.Metadata().CurrentSchema()

	columns := []struct {
		name string
		typ  iceberg.Type
		doc  string
	}{
		{
			"raw_evidence_bucket",
			iceberg.PrimitiveTypes.String,
			"RustFS bucket containing the exact producer request body",
		},
		{
			"raw_evidence_key",
			iceberg.PrimitiveTypes.String,
			"S3 object key for the exact producer request body",
		},
		{
			"raw_evidence_version_id",
			iceberg.PrimitiveTypes.String,
			"Immutable S3 object version ID",
		},
		{
			"raw_evidence_sha256",
			iceberg.PrimitiveTypes.String,
			"SHA-256 of the exact producer request bytes",
		},
		{
			"raw_evidence_size",
			iceberg.PrimitiveTypes.Int64,
			"Exact producer request size in bytes",
		},
	}

	missing := make([]struct {
		name string
		typ  iceberg.Type
		doc  string
	}, 0, len(columns))

	for _, column := range columns {
		if _, ok := current.FindFieldByName(column.name); !ok {
			missing = append(missing, column)
		}
	}

	if len(missing) == 0 {
		return tbl, nil
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	txn := tbl.NewTransaction()
	update := txn.UpdateSchema(true, false)

	for _, column := range missing {
		update.AddColumn(
			[]string{column.name},
			column.typ,
			column.doc,
			false,
			nil,
		)
	}

	if err := update.Commit(); err != nil {
		return nil, fmt.Errorf("stage raw evidence schema columns: %w", err)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	updated, err := txn.Commit(ctx)
	if err != nil {
		return nil, fmt.Errorf("commit raw evidence schema evolution: %w", err)
	}

	return updated, nil
}

func eventDedupKey(
	tenantID string,
	sourceID string,
	eventSource string,
	eventID string,
) string {
	material := tenantID + "\x00" +
		sourceID + "\x00" +
		eventSource + "\x00" +
		eventID

	sum := sha256.Sum256([]byte(material))
	return hex.EncodeToString(sum[:])
}

func (w *Writer) existingEventKeys(
	ctx context.Context,
	tbl *table.Table,
	dedupKeys []string,
) (map[string]struct{}, error) {
	found := make(map[string]struct{})

	if ctx == nil {
		return nil, errors.New("deduplication scan context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if tbl == nil {
		return nil, errors.New("Iceberg table is nil")
	}
	if len(dedupKeys) == 0 || tbl.CurrentSnapshot() == nil {
		return found, nil
	}

	scan := tbl.Scan(
		table.WithSelectedFields("dedup_key"),
		table.WithRowFilter(
			iceberg.IsIn(
				iceberg.Reference("dedup_key"),
				dedupKeys...,
			),
		),
	)

	_, batches, err := scan.ToArrowRecords(ctx)
	if err != nil {
		return nil, fmt.Errorf("execute Iceberg deduplication scan: %w", err)
	}

	for batch, batchErr := range batches {
		if batch == nil {
			if batchErr != nil {
				return nil, batchErr
			}
			continue
		}

		if batchErr != nil {
			batch.Release()
			return nil, fmt.Errorf("read Iceberg deduplication batch: %w", batchErr)
		}

		if err := ctx.Err(); err != nil {
			batch.Release()
			return nil, err
		}

		if batch.NumCols() != 1 {
			batch.Release()
			return nil, fmt.Errorf(
				"Iceberg dedup_key scan returned %d columns; expected 1",
				batch.NumCols(),
			)
		}

		column, ok := batch.Column(0).(*array.String)
		if !ok {
			batch.Release()
			return nil, errors.New(
				"Iceberg dedup_key scan returned a non-string column",
			)
		}

		for i := 0; i < column.Len(); i++ {
			if !column.IsNull(i) {
				found[column.Value(i)] = struct{}{}
			}
		}

		batch.Release()
	}

	return found, nil
}

func checkpointKey(topic string, partition int32) string {
	return checkpointPrefix +
		topic +
		"." +
		strconv.FormatInt(int64(partition), 10)
}

// headers rejects duplicate Observa-owned headers while allowing unrelated
// Kafka headers to repeat.
func headers(values []kgo.RecordHeader) (map[string]string, error) {
	out := make(map[string]string, len(values))
	seenObserva := make(map[string]struct{}, len(values))

	for _, header := range values {
		if isObservaHeader(header.Key) {
			if _, exists := seenObserva[header.Key]; exists {
				return nil, fmt.Errorf(
					"duplicate Observa Kafka header %q",
					header.Key,
				)
			}
			seenObserva[header.Key] = struct{}{}
		}

		out[header.Key] = string(header.Value)
	}

	required := []string{
		"observa_tenant_id",
		"observa_source_id",
		"observa_ingestion_id",
		"observa_received_at",
		"observa_contract_version",
	}

	for _, key := range required {
		value := strings.TrimSpace(out[key])
		if value == "" {
			return nil, fmt.Errorf(
				"required Observa Kafka header %q is missing or blank",
				key,
			)
		}
		out[key] = value
	}

	return out, nil
}

func isObservaHeader(key string) bool {
	switch key {
	case "observa_tenant_id",
		"observa_source_id",
		"observa_ingestion_id",
		"observa_received_at",
		"observa_contract_version",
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

func makeArrowTable(
	rows []eventRow,
	icebergSchema *iceberg.Schema,
) (arrow.Table, error) {
	if len(rows) == 0 {
		return nil, errors.New("cannot build an Arrow table from zero rows")
	}

	schema, err := writerArrowSchema(icebergSchema)
	if err != nil {
		return nil, err
	}

	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()

	for _, row := range rows {
		for i, value := range []string{
			row.tenantID,
			row.sourceID,
			row.ingestionID,
			row.eventID,
			row.eventSource,
			row.eventType,
			row.eventName,
			row.eventTime,
			row.receivedAt,
			row.topic,
		} {
			builder.Field(i).(*array.StringBuilder).Append(value)
		}

		builder.Field(10).(*array.Int32Builder).Append(row.partition)
		builder.Field(11).(*array.Int64Builder).Append(row.offset)
		builder.Field(12).(*array.StringBuilder).Append(row.key)
		builder.Field(13).(*array.StringBuilder).Append(row.raw)
		builder.Field(14).(*array.StringBuilder).Append(row.dedupKey)
		builder.Field(15).(*array.StringBuilder).Append(row.contractVersion)

		appendOptionalString(
			builder.Field(16).(*array.StringBuilder),
			row.rawEvidenceBucket,
		)
		appendOptionalString(
			builder.Field(17).(*array.StringBuilder),
			row.rawEvidenceKey,
		)
		appendOptionalString(
			builder.Field(18).(*array.StringBuilder),
			row.rawEvidenceVersionID,
		)
		appendOptionalString(
			builder.Field(19).(*array.StringBuilder),
			row.rawEvidenceSHA256,
		)

		if row.rawEvidenceSize > 0 {
			builder.Field(20).(*array.Int64Builder).Append(row.rawEvidenceSize)
		} else {
			builder.Field(20).(*array.Int64Builder).AppendNull()
		}
	}

	record := builder.NewRecordBatch()
	defer record.Release()

	return array.NewTableFromRecords(
		schema,
		[]arrow.RecordBatch{record},
	), nil
}

func appendOptionalString(
	builder *array.StringBuilder,
	value string,
) {
	if value == "" {
		builder.AppendNull()
		return
	}

	builder.Append(value)
}

func writerArrowSchema(
	icebergSchema *iceberg.Schema,
) (*arrow.Schema, error) {
	if icebergSchema == nil {
		return nil, errors.New("Iceberg schema is nil")
	}

	writerSchema, err := icebergSchema.Select(
		true,
		"tenant_id",
		"source_id",
		"ingestion_id",
		"event_id",
		"event_source",
		"event_type",
		"event_name",
		"event_time",
		"received_at",
		"kafka_topic",
		"kafka_partition",
		"kafka_offset",
		"kafka_key",
		"event_json",
		"dedup_key",
		"contract_version",
		"raw_evidence_bucket",
		"raw_evidence_key",
		"raw_evidence_version_id",
		"raw_evidence_sha256",
		"raw_evidence_size",
	)
	if err != nil {
		return nil, fmt.Errorf("select Iceberg event writer columns: %w", err)
	}

	schema, err := table.SchemaToArrowSchema(writerSchema, nil, true, false)
	if err != nil {
		return nil, fmt.Errorf("convert Iceberg schema to Arrow: %w", err)
	}

	expected := []struct {
		name string
		typ  arrow.Type
	}{
		{"tenant_id", arrow.STRING},
		{"source_id", arrow.STRING},
		{"ingestion_id", arrow.STRING},
		{"event_id", arrow.STRING},
		{"event_source", arrow.STRING},
		{"event_type", arrow.STRING},
		{"event_name", arrow.STRING},
		{"event_time", arrow.STRING},
		{"received_at", arrow.STRING},
		{"kafka_topic", arrow.STRING},
		{"kafka_partition", arrow.INT32},
		{"kafka_offset", arrow.INT64},
		{"kafka_key", arrow.STRING},
		{"event_json", arrow.STRING},
		{"dedup_key", arrow.STRING},
		{"contract_version", arrow.STRING},
		{"raw_evidence_bucket", arrow.STRING},
		{"raw_evidence_key", arrow.STRING},
		{"raw_evidence_version_id", arrow.STRING},
		{"raw_evidence_sha256", arrow.STRING},
		{"raw_evidence_size", arrow.INT64},
	}

	fields := schema.Fields()

	if len(fields) != len(expected) {
		return nil, fmt.Errorf(
			"Iceberg writer schema has %d fields; expected %d",
			len(fields),
			len(expected),
		)
	}

	for i, expectedField := range expected {
		actual := fields[i]

		if actual.Name != expectedField.name {
			return nil, fmt.Errorf(
				"Iceberg writer schema field %d is %q; expected %q",
				i,
				actual.Name,
				expectedField.name,
			)
		}

		if actual.Type.ID() != expectedField.typ {
			return nil, fmt.Errorf(
				"Iceberg field %q has Arrow type %s; expected %s",
				actual.Name,
				actual.Type,
				expectedField.typ,
			)
		}
	}

	return schema, nil
}
