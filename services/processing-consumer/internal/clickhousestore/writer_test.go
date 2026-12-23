package clickhousestore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/observa-platform/observa/libs/eventcontract"
	"github.com/observa-platform/observa/services/processing-consumer/internal/icebergstore"
	"github.com/observa-platform/observa/services/processing-consumer/internal/testevent"
	"github.com/twmb/franz-go/pkg/kgo"
)

type capturedRequest struct {
	query    string
	token    string
	user     string
	password string
	body     []byte
}

// fakeClickHouse emulates the ClickHouse HTTP interface. Readiness probes
// (SELECT) succeed; inserts return the scripted statuses in order.
type fakeClickHouse struct {
	mu           sync.Mutex
	requests     []capturedRequest
	insertStatus []int
}

func (f *fakeClickHouse) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	user, password, _ := r.BasicAuth()

	f.mu.Lock()
	req := capturedRequest{
		query:    r.URL.Query().Get("query"),
		token:    r.URL.Query().Get("insert_deduplication_token"),
		user:     user,
		password: password,
		body:     body,
	}
	f.requests = append(f.requests, req)
	status := http.StatusOK
	if strings.HasPrefix(req.query, "INSERT") && len(f.insertStatus) > 0 {
		status = f.insertStatus[0]
		f.insertStatus = f.insertStatus[1:]
	}
	f.mu.Unlock()

	w.WriteHeader(status)
	if status != http.StatusOK {
		_, _ = io.WriteString(w, "Code: 27. DB::Exception: secret-row-content tenant-a")
	}
}

func (f *fakeClickHouse) inserts() []capturedRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []capturedRequest
	for _, r := range f.requests {
		if strings.HasPrefix(r.query, "INSERT") {
			out = append(out, r)
		}
	}
	return out
}

func newTestWriter(t *testing.T, maxBatchRows int) (*Writer, *fakeClickHouse) {
	t.Helper()
	fake := &fakeClickHouse{}
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)

	w, err := NewWriter(context.Background(), Config{
		Endpoint:       server.URL,
		Database:       "observa",
		Table:          "normalized_events",
		Username:       "writer",
		Password:       "s3cret",
		RequestTimeout: 5 * time.Second,
		MaxBatchRows:   maxBatchRows,
	})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	return w, fake
}

func eventRecords(t *testing.T, offsets ...int64) []icebergstore.EventRecord {
	t.Helper()
	out := make([]icebergstore.EventRecord, 0, len(offsets))
	for _, offset := range offsets {
		record := testevent.Record(0, offset, testevent.Options{EventID: fmt.Sprintf("evt-%d", offset), Evidence: true})
		event, err := eventcontract.Decode(record.Value)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, icebergstore.EventRecord{Record: record, Event: event})
	}
	return out
}

func decodeRows(t *testing.T, body []byte) []map[string]any {
	t.Helper()
	var rows []map[string]any
	scanner := bufio.NewScanner(bytes.NewReader(body))
	scanner.Buffer(make([]byte, 1<<20), 1<<20)
	for scanner.Scan() {
		var row map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
			t.Fatalf("row is not JSON: %v", err)
		}
		rows = append(rows, row)
	}
	return rows
}

func TestWriteBatchSendsNormalizedRowsMatchingTheDDL(t *testing.T) {
	w, fake := newTestWriter(t, 100)
	items := eventRecords(t, 7)

	if err := w.WriteBatch(context.Background(), items); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	inserts := fake.inserts()
	if len(inserts) != 1 {
		t.Fatalf("inserts = %d, want 1", len(inserts))
	}
	insert := inserts[0]
	if insert.query != "INSERT INTO observa.normalized_events FORMAT JSONEachRow" {
		t.Fatalf("query = %q", insert.query)
	}
	if insert.user != "writer" || insert.password != "s3cret" {
		t.Fatal("basic auth credentials were not sent")
	}

	rows := decodeRows(t, insert.body)
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	row := rows[0]

	// event_json must be the exact source bytes.
	if row["event_json"] != string(items[0].Record.Value) {
		t.Fatal("event_json differs from the Kafka value")
	}
	for column, want := range map[string]any{
		"tenant_id":           testevent.TenantID,
		"source_id":           testevent.SourceID,
		"event_id":            "evt-7",
		"event_time":          "2026-12-01 10:00:00.000000000",
		"received_at":         "2026-12-01 10:00:01.123456789",
		"kafka_topic":         testevent.Topic,
		"kafka_offset":        float64(7),
		"outcome":             "succeeded",
		"contract_version":    "1",
		"raw_evidence_bucket": "raw-evidence",
	} {
		if row[column] != want {
			t.Fatalf("%s = %v, want %v", column, row[column], want)
		}
	}
	if key, _ := row["dedup_key"].(string); len(key) != 64 {
		t.Fatalf("dedup_key must be 64 hex characters (FixedString(64)), got %q", key)
	}
	if row["version"] != float64(time.Date(2026, 12, 1, 10, 0, 1, 123456789, time.UTC).UnixNano()) {
		t.Fatalf("version = %v, want received_at in nanoseconds", row["version"])
	}
}

func TestDedupKeyIsLogicalIdentityNotKafkaCoordinates(t *testing.T) {
	a := testevent.Record(0, 1, testevent.Options{EventID: "same"})
	b := testevent.Record(3, 999, testevent.Options{EventID: "same"})
	c := testevent.Record(0, 1, testevent.Options{EventID: "other"})

	rows := make([]row, 0, 3)
	for _, r := range []*kgo.Record{a, b, c} {
		event, err := eventcontract.Decode(r.Value)
		if err != nil {
			t.Fatal(err)
		}
		normalized, err := normalize(r, event)
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, normalized)
	}

	if rows[0].DedupKey != rows[1].DedupKey {
		t.Fatal("same logical event at different coordinates must share a dedup key")
	}
	if rows[0].DedupKey == rows[2].DedupKey {
		t.Fatal("different events must not share a dedup key")
	}
}

func TestInsertDeduplicationTokensAreStableForIdenticalChunks(t *testing.T) {
	w, fake := newTestWriter(t, 2)
	items := eventRecords(t, 1, 2, 3)

	for i := 0; i < 2; i++ { // a retry of the same batch
		if err := w.WriteBatch(context.Background(), items); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
	}
	if err := w.WriteBatch(context.Background(), items[1:]); err != nil { // different boundaries
		t.Fatalf("WriteBatch: %v", err)
	}

	inserts := fake.inserts()
	if len(inserts) != 5 {
		t.Fatalf("inserts = %d, want 5 (2 chunks x 2 retries + 1)", len(inserts))
	}
	if inserts[0].token == "" || inserts[0].token == inserts[1].token {
		t.Fatal("each chunk needs its own non-empty token")
	}
	if inserts[0].token != inserts[2].token || inserts[1].token != inserts[3].token {
		t.Fatal("retrying identical chunks must reuse identical tokens")
	}
	if inserts[4].token == inserts[0].token || inserts[4].token == inserts[1].token {
		t.Fatal("a chunk with different records must not reuse a token")
	}
}

func TestDateTime64Boundaries(t *testing.T) {
	cases := []struct {
		eventTime string
		valid     bool
	}{
		{"1900-01-01T00:00:00Z", true},
		{"1899-12-31T23:59:59.999999999Z", false},
		{"2262-04-11T23:47:16Z", true},
		{"2262-04-11T23:47:16.000000001Z", false},
		{"0001-01-01T00:00:00Z", false},
		{"9999-12-31T23:59:59Z", false},
		// Offsets are normalised to UTC before the range check.
		{"1900-01-01T00:59:59+01:00", false},
	}

	for _, tc := range cases {
		t.Run(tc.eventTime, func(t *testing.T) {
			record := testevent.Record(0, 1, testevent.Options{EventTime: tc.eventTime})
			event, err := eventcontract.Decode(record.Value)
			if err != nil {
				t.Fatalf("event must be contract-valid: %v", err)
			}

			err = ValidateRecord(record, event)
			if tc.valid && err != nil {
				t.Fatalf("rejected: %v", err)
			}
			if !tc.valid && !errors.Is(err, ErrInvalidRecord) {
				t.Fatalf("expected ErrInvalidRecord, got %v", err)
			}
		})
	}
}

func TestReceivedAtMustFitVersionAndDateTime64(t *testing.T) {
	for _, receivedAt := range []string{"1969-12-31T23:59:59Z", "2262-04-12T00:00:00Z"} {
		record := testevent.Record(0, 1, testevent.Options{ReceivedAt: receivedAt})
		event, _ := eventcontract.Decode(record.Value)
		if err := ValidateRecord(record, event); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("received_at %s: expected ErrInvalidRecord, got %v", receivedAt, err)
		}
	}
}

func TestInvalidUTF8IsRejectedNotRewritten(t *testing.T) {
	cases := map[string]func(*kgo.Record){
		"payload": func(r *kgo.Record) {
			r.Value = bytes.Replace(r.Value, []byte("checkout.completed"), []byte("checkout.\xffcompleted"), 1)
		},
		"key":    func(r *kgo.Record) { r.Key = []byte("tenant-a:\xfe") },
		"header": func(r *kgo.Record) { testevent.SetHeader(r, "observa_ingestion_id", []byte("ing-\xff")) },
	}

	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			w, fake := newTestWriter(t, 10)
			record := testevent.Record(0, 1, testevent.Options{})
			event, err := eventcontract.Decode(record.Value)
			if err != nil {
				t.Fatal(err)
			}
			mutate(record)

			err = w.WriteBatch(context.Background(), []icebergstore.EventRecord{{Record: record, Event: event}})
			if !errors.Is(err, ErrInvalidRecord) {
				t.Fatalf("expected ErrInvalidRecord, got %v", err)
			}
			if len(fake.inserts()) != 0 {
				t.Fatal("an insert was issued for a record that would have been silently altered")
			}
		})
	}
}

func TestNormalizationFailureSendsNoInsert(t *testing.T) {
	w, fake := newTestWriter(t, 10)
	items := eventRecords(t, 1, 2)
	items[1].Record.Headers = items[1].Record.Headers[:0] // trusted metadata missing

	if err := w.WriteBatch(context.Background(), items); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("expected ErrInvalidRecord, got %v", err)
	}
	if len(fake.inserts()) != 0 {
		t.Fatal("no chunk may be inserted before the whole batch normalizes")
	}
}

func TestHTTPStatusClassification(t *testing.T) {
	cases := []struct {
		status int
		fatal  bool
	}{
		{http.StatusBadRequest, true}, // ambiguous: data or schema; stop, never DLQ
		{http.StatusUnauthorized, true},
		{http.StatusForbidden, true},
		{http.StatusNotFound, true},
		{http.StatusRequestTimeout, false},
		{http.StatusTooManyRequests, false},
		{http.StatusInternalServerError, false},
		{http.StatusServiceUnavailable, false},
	}

	for _, tc := range cases {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			w, fake := newTestWriter(t, 10)
			fake.insertStatus = []int{tc.status}

			err := w.WriteBatch(context.Background(), eventRecords(t, 1))

			var httpErr *HTTPError
			if !errors.As(err, &httpErr) || httpErr.StatusCode != tc.status {
				t.Fatalf("expected HTTPError %d, got %v", tc.status, err)
			}
			var fatal interface{ Fatal() bool }
			if !errors.As(err, &fatal) || fatal.Fatal() != tc.fatal {
				t.Fatalf("fatal = %v, want %v", fatal != nil && fatal.Fatal(), tc.fatal)
			}
			if errors.Is(err, ErrInvalidRecord) {
				t.Fatal("a server rejection must not be classified as a record error")
			}
			if strings.Contains(err.Error(), "secret-row-content") {
				t.Fatal("the response body leaked into the error")
			}
		})
	}
}

func TestNewWriterRejectsUnsafeConfigurationBeforeAnyRequest(t *testing.T) {
	fake := &fakeClickHouse{}
	server := httptest.NewServer(fake)
	defer server.Close()

	cases := map[string]Config{
		"table injection":     {Endpoint: server.URL, Database: "observa", Table: "events; DROP TABLE x"},
		"database injection":  {Endpoint: server.URL, Database: "observa.other", Table: "events"},
		"credentials in URL":  {Endpoint: strings.Replace(server.URL, "http://", "http://user:pw@", 1), Database: "observa", Table: "events"},
		"query string in URL": {Endpoint: server.URL + "/?database=other", Database: "observa", Table: "events"},
		"non-HTTP scheme":     {Endpoint: "ftp://clickhouse", Database: "observa", Table: "events"},
		"negative batch size": {Endpoint: server.URL, Database: "observa", Table: "events", MaxBatchRows: -1},
	}

	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := NewWriter(context.Background(), cfg); err == nil {
				t.Fatal("expected configuration error")
			}
		})
	}
	if len(fake.requests) != 0 {
		t.Fatalf("invalid configuration reached the network: %d requests", len(fake.requests))
	}
}

func TestWriteBatchHonoursContextDeadline(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Query().Get("query"), "INSERT") {
			<-release
		}
	}))
	defer server.Close()
	defer close(release)

	w, err := NewWriter(context.Background(), Config{Endpoint: server.URL, Database: "observa", Table: "events", RequestTimeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err = w.WriteBatch(ctx, eventRecords(t, 1))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the attempt deadline to abort the insert, got %v", err)
	}
	var fatal interface{ Fatal() bool }
	if errors.As(err, &fatal) && fatal.Fatal() {
		t.Fatal("a timeout must stay retryable")
	}
}
