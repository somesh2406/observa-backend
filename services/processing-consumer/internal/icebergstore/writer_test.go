package icebergstore

import (
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/hadoop"
	"github.com/apache/iceberg-go/table"
	"github.com/observa-platform/observa/libs/eventcontract"
	"github.com/observa-platform/observa/services/processing-consumer/internal/testevent"
)

// localTable creates a real Iceberg table in a local Hadoop catalog with the
// same schema and partition spec NewWriter provisions in Polaris.
func localTable(t *testing.T, schema *iceberg.Schema) (*Writer, catalog.Catalog) {
	t.Helper()
	if runtime.GOOS == "windows" {
		// iceberg-go v0.8.0's Hadoop catalog passes the absolute warehouse
		// path (C:\...) to its FileIO registry, which reads the drive letter
		// as a URL scheme. Run these tests on Linux (CI or WSL).
		t.Skip("iceberg-go Hadoop catalog does not support Windows drive-letter paths")
	}
	ctx := context.Background()

	warehouse := "file:" + filepath.ToSlash(t.TempDir())
	cat, err := hadoop.NewCatalog(ctx, "test", warehouse, nil)
	if err != nil {
		t.Fatalf("hadoop.NewCatalog: %v", err)
	}

	if err := cat.CreateNamespace(ctx, table.Identifier{"observa"}, nil); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}

	fieldID := 1000
	spec, err := iceberg.NewPartitionSpecOpts(iceberg.AddPartitionFieldBySourceID(
		15, "dedup_bucket", iceberg.BucketTransform{NumBuckets: 16}, schema, &fieldID,
	))
	if err != nil {
		t.Fatalf("partition spec: %v", err)
	}

	ident := catalog.ToIdentifier("observa", "events")
	if _, err := cat.CreateTable(ctx, ident, schema,
		catalog.WithPartitionSpec(&spec),
		catalog.WithProperties(iceberg.Properties{table.PropertyFormatVersion: "2"}),
	); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}

	return &Writer{catalog: cat, ident: ident}, cat
}

func item(t *testing.T, partition int32, offset int64, eventID string, evidence bool) EventRecord {
	t.Helper()
	record := testevent.Record(partition, offset, testevent.Options{EventID: eventID, Evidence: evidence})
	event, err := eventcontract.Decode(record.Value)
	if err != nil {
		t.Fatal(err)
	}
	return EventRecord{Record: record, Event: event}
}

type storedRow struct {
	eventID  string
	offset   int64
	sha256   string
	eventRaw string
}

func readRows(t *testing.T, w *Writer) ([]storedRow, *table.Table) {
	t.Helper()
	ctx := context.Background()

	tbl, err := w.catalog.LoadTable(ctx, w.ident)
	if err != nil {
		t.Fatalf("LoadTable: %v", err)
	}
	if tbl.CurrentSnapshot() == nil {
		return nil, tbl
	}

	_, batches, err := tbl.Scan(table.WithSelectedFields("event_id", "kafka_offset", "raw_evidence_sha256", "event_json")).ToArrowRecords(ctx)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}

	var rows []storedRow
	for batch, batchErr := range batches {
		if batchErr != nil {
			t.Fatalf("scan batch: %v", batchErr)
		}
		schema := batch.Schema()
		col := func(name string) int {
			idx := schema.FieldIndices(name)
			if len(idx) != 1 {
				t.Fatalf("column %s missing", name)
			}
			return idx[0]
		}
		ids := batch.Column(col("event_id")).(*array.String)
		offsets := batch.Column(col("kafka_offset")).(*array.Int64)
		shas := batch.Column(col("raw_evidence_sha256")).(*array.String)
		raws := batch.Column(col("event_json")).(*array.String)
		for i := 0; i < int(batch.NumRows()); i++ {
			row := storedRow{eventID: ids.Value(i), offset: offsets.Value(i), eventRaw: raws.Value(i)}
			if !shas.IsNull(i) {
				row.sha256 = shas.Value(i)
			}
			rows = append(rows, row)
		}
		batch.Release()
	}

	sort.Slice(rows, func(i, j int) bool { return rows[i].offset < rows[j].offset })
	return rows, tbl
}

func eventIDs(rows []storedRow) string {
	ids := make([]string, len(rows))
	for i, r := range rows {
		ids[i] = r.eventID
	}
	return strings.Join(ids, ",")
}

func TestWriteBatchPersistsRowsAndCheckpointMetadata(t *testing.T) {
	w, _ := localTable(t, eventSchema())
	batch := []EventRecord{item(t, 0, 10, "a", false), item(t, 0, 11, "b", true), item(t, 0, 12, "c", false)}

	if err := w.WriteBatch(context.Background(), batch); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	rows, tbl := readRows(t, w)
	if got := eventIDs(rows); got != "a,b,c" {
		t.Fatalf("rows = %s, want a,b,c", got)
	}
	if rows[1].sha256 == "" || rows[0].sha256 != "" {
		t.Fatal("evidence columns must be set only for records that carry evidence")
	}
	if rows[0].eventRaw != string(batch[0].Record.Value) {
		t.Fatal("event_json must preserve the exact Kafka value")
	}

	checkpoint := tbl.CurrentSnapshot().Summary.Properties[checkpointKey(testevent.Topic, 0)]
	if checkpoint != "12" {
		t.Fatalf("checkpoint metadata = %q, want 12", checkpoint)
	}
}

// Replaying an already persisted batch (for example after ClickHouse failed)
// must not duplicate rows or create a snapshot.
func TestReplayOfPersistedBatchIsIdempotent(t *testing.T) {
	w, _ := localTable(t, eventSchema())
	batch := []EventRecord{item(t, 0, 10, "a", false), item(t, 0, 11, "b", false)}

	if err := w.WriteBatch(context.Background(), batch); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	_, before := readRows(t, w)

	if err := w.WriteBatch(context.Background(), batch); err != nil {
		t.Fatalf("replay: %v", err)
	}
	rows, after := readRows(t, w)

	if got := eventIDs(rows); got != "a,b" {
		t.Fatalf("rows after replay = %s, want a,b", got)
	}
	if before.CurrentSnapshot().SnapshotID != after.CurrentSnapshot().SnapshotID {
		t.Fatal("a fully duplicate replay must not create a snapshot")
	}
}

// Regression test for H1: after a topic is recreated (or the consumer fails
// over to another cluster) new events can arrive at offsets at or below the
// stored checkpoint. They must be persisted, not skipped.
func TestNewEventsBelowCheckpointAreNotSkipped(t *testing.T) {
	w, _ := localTable(t, eventSchema())

	if err := w.WriteBatch(context.Background(), []EventRecord{item(t, 0, 100, "old-1", false), item(t, 0, 101, "old-2", false)}); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	recreated := []EventRecord{item(t, 0, 0, "new-1", false), item(t, 0, 1, "new-2", false)}
	if err := w.WriteBatch(context.Background(), recreated); err != nil {
		t.Fatalf("WriteBatch after offset reset: %v", err)
	}

	rows, _ := readRows(t, w)
	if got := eventIDs(rows); got != "new-1,new-2,old-1,old-2" {
		t.Fatalf("rows = %s, want the new events persisted alongside the old ones", got)
	}
}

func TestLogicalDuplicateAtNewOffsetIsNotAppended(t *testing.T) {
	w, _ := localTable(t, eventSchema())

	if err := w.WriteBatch(context.Background(), []EventRecord{item(t, 0, 10, "a", false)}); err != nil {
		t.Fatal(err)
	}
	// Same tenant/source/event id resent by the producer: new coordinates.
	if err := w.WriteBatch(context.Background(), []EventRecord{item(t, 2, 500, "a", false), item(t, 2, 501, "b", false)}); err != nil {
		t.Fatal(err)
	}
	// Duplicate within a single batch.
	if err := w.WriteBatch(context.Background(), []EventRecord{item(t, 1, 7, "c", false), item(t, 1, 8, "c", false)}); err != nil {
		t.Fatal(err)
	}

	rows, _ := readRows(t, w)
	if got := eventIDs(rows); got != "c,a,b" {
		t.Fatalf("rows = %s, want each logical event once (c,a,b by offset)", got)
	}
}

func TestEvidenceMismatchIsPermanentAndWritesNothing(t *testing.T) {
	w, _ := localTable(t, eventSchema())

	good := item(t, 0, 1, "a", true)
	bad := item(t, 0, 2, "b", true)
	testevent.SetHeader(bad.Record, "observa_evidence_sha256", []byte(strings.Repeat("0", 64)))

	err := w.WriteBatch(context.Background(), []EventRecord{good, bad})
	if !errors.Is(err, ErrInvalidEvidenceReference) {
		t.Fatalf("expected ErrInvalidEvidenceReference, got %v", err)
	}

	partial := item(t, 0, 3, "c", true)
	testevent.RemoveHeader(partial.Record, "observa_evidence_size")
	if err := w.WriteBatch(context.Background(), []EventRecord{partial}); !errors.Is(err, ErrInvalidEvidenceReference) {
		t.Fatalf("partial evidence: expected ErrInvalidEvidenceReference, got %v", err)
	}

	if rows, _ := readRows(t, w); len(rows) != 0 {
		t.Fatalf("records were persisted despite invalid evidence: %s", eventIDs(rows))
	}
}

func TestRecordErrorsAreClassifiedAsInvalidRecord(t *testing.T) {
	w, _ := localTable(t, eventSchema())

	missing := item(t, 0, 1, "a", false)
	testevent.RemoveHeader(missing.Record, "observa_source_id")
	if err := w.WriteBatch(context.Background(), []EventRecord{missing}); !errors.Is(err, ErrInvalidRecord) || isFatal(err) {
		t.Fatalf("missing header: expected non-fatal ErrInvalidRecord, got %v", err)
	}

	noID := item(t, 0, 2, "b", false)
	noID.Event.ID = " "
	if err := w.WriteBatch(context.Background(), []EventRecord{noID}); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("missing identity: expected ErrInvalidRecord, got %v", err)
	}
}

func TestIncompatibleTableSchemaIsFatal(t *testing.T) {
	fields := eventSchema().Fields()
	for i := range fields {
		if fields[i].Name == "kafka_offset" {
			fields[i].Type = iceberg.PrimitiveTypes.String // incompatible column type
		}
	}
	w, _ := localTable(t, iceberg.NewSchema(0, fields...))

	err := w.WriteBatch(context.Background(), []EventRecord{item(t, 0, 1, "a", false)})
	if !isFatal(err) {
		t.Fatalf("expected a fatal schema error, got %v", err)
	}
	if errors.Is(err, ErrInvalidRecord) {
		t.Fatal("a schema problem must not be reported as a record error")
	}
}

func TestWriteBatchStopsOnCancelledContext(t *testing.T) {
	w, _ := localTable(t, eventSchema())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := w.WriteBatch(ctx, []EventRecord{item(t, 0, 1, "a", false)})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if rows, _ := readRows(t, w); len(rows) != 0 {
		t.Fatal("a cancelled write persisted rows")
	}
}

func TestClosedWriterRejectsWritesAndReadiness(t *testing.T) {
	w, _ := localTable(t, eventSchema())
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second Close must be a no-op: %v", err)
	}

	if err := w.WriteBatch(context.Background(), []EventRecord{item(t, 0, 1, "a", false)}); err == nil {
		t.Fatal("closed writer accepted a write")
	}
	if err := w.Ready(context.Background()); err == nil {
		t.Fatal("closed writer reported ready")
	}
}

func TestOutOfOrderBatchIsRejectedBeforeWriting(t *testing.T) {
	w, _ := localTable(t, eventSchema())
	batch := []EventRecord{item(t, 0, 11, "a", false), item(t, 0, 10, "b", false)}

	if err := w.WriteBatch(context.Background(), batch); err == nil || !strings.Contains(err.Error(), "not strictly ordered") {
		t.Fatalf("expected ordering error, got %v", err)
	}
	if rows, _ := readRows(t, w); len(rows) != 0 {
		t.Fatal("an out-of-order batch was persisted")
	}
}

func TestEvidenceReferenceParsing(t *testing.T) {
	record := testevent.Record(0, 1, testevent.Options{Evidence: true})
	metadata := map[string]string{}
	for _, h := range record.Headers {
		metadata[h.Key] = string(h.Value)
	}

	ref, err := parseEvidenceReference(metadata)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if err := validateEvidenceReference(record.Value, ref); err != nil {
		t.Fatalf("matching evidence rejected: %v", err)
	}

	for name, mutate := range map[string]func(map[string]string){
		"uppercase digest is canonicalised": nil,
		"size mismatch":                     func(m map[string]string) { m["observa_evidence_size"] = "1" },
		"non-hex digest":                    func(m map[string]string) { m["observa_evidence_sha256"] = strings.Repeat("z", 64) },
		"short digest":                      func(m map[string]string) { m["observa_evidence_sha256"] = "abcd" },
		"zero size":                         func(m map[string]string) { m["observa_evidence_size"] = "0" },
		"blank key":                         func(m map[string]string) { m["observa_evidence_key"] = " " },
	} {
		t.Run(name, func(t *testing.T) {
			m := map[string]string{}
			for k, v := range metadata {
				m[k] = v
			}
			if mutate == nil {
				m["observa_evidence_sha256"] = strings.ToUpper(m["observa_evidence_sha256"])
				ref, err := parseEvidenceReference(m)
				if err != nil || validateEvidenceReference(record.Value, ref) != nil {
					t.Fatalf("uppercase digest rejected: %v", err)
				}
				return
			}
			mutate(m)
			ref, err := parseEvidenceReference(m)
			if err == nil {
				err = validateEvidenceReference(record.Value, ref)
			}
			if !errors.Is(err, ErrInvalidEvidenceReference) {
				t.Fatalf("expected ErrInvalidEvidenceReference, got %v", err)
			}
		})
	}
}

func TestWriterArrowSchemaMatchesProvisionedSchema(t *testing.T) {
	schema, err := writerArrowSchema(eventSchema())
	if err != nil {
		t.Fatalf("writerArrowSchema: %v", err)
	}
	if schema.NumFields() != 21 {
		t.Fatalf("writer schema has %d fields, want 21", schema.NumFields())
	}
}
