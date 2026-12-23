package clickhouse

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

// fakeClickHouse records requests and answers with a scripted response.
type fakeClickHouse struct {
	mu       sync.Mutex
	requests []recorded
	respond  func(w http.ResponseWriter, r *http.Request, sql string)
}

type recorded struct {
	sql    string
	params url.Values
	user   string
	pass   string
}

func (f *fakeClickHouse) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	sql := string(body)
	user, pass, _ := r.BasicAuth()
	f.mu.Lock()
	f.requests = append(f.requests, recorded{sql: sql, params: r.URL.Query(), user: user, pass: pass})
	respond := f.respond
	f.mu.Unlock()
	if strings.Contains(sql, "LIMIT 0") { // readiness probe
		return
	}
	if respond != nil {
		respond(w, r, sql)
	}
}

func (f *fakeClickHouse) last() recorded {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests[len(f.requests)-1]
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func testConfig(endpoint string) Config {
	return Config{
		Endpoint:              endpoint,
		Database:              "observa",
		Table:                 "normalized_events",
		Username:              "reader",
		Password:              "secret",
		DialTimeout:           time.Second,
		QueryTimeout:          2 * time.Second,
		MaxOpenConnections:    4,
		MaxIdleConnections:    2,
		IdleConnectionTimeout: time.Minute,
		MaxConcurrentQueries:  2,
		QueueTimeout:          50 * time.Millisecond,
		MaxMemoryUsageBytes:   1 << 20,
		MaxRowsToRead:         1000,
	}
}

func newTestClient(t *testing.T, fake *fakeClickHouse, mutate ...func(*Config)) *Client {
	t.Helper()
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	cfg := testConfig(server.URL)
	for _, m := range mutate {
		m(&cfg)
	}
	client, err := New(context.Background(), cfg, quietLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func respondRows(rows ...string) func(http.ResponseWriter, *http.Request, string) {
	return func(w http.ResponseWriter, _ *http.Request, _ string) {
		for _, row := range rows {
			_, _ = io.WriteString(w, row+"\n")
		}
	}
}

func TestNewVerifiesTableAccess(t *testing.T) {
	fake := &fakeClickHouse{}
	newTestClient(t, fake)
	got := fake.last()
	if got.sql != "SELECT 1 FROM observa.normalized_events LIMIT 0\nFORMAT JSONEachRow" {
		t.Errorf("readiness sql = %q", got.sql)
	}
	if got.user != "reader" || got.pass != "secret" {
		t.Error("basic auth credentials not sent")
	}

	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-ClickHouse-Exception-Code", "60")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "Code: 60. DB::Exception: Table observa.normalized_events does not exist")
	}))
	defer failing.Close()
	_, err := New(context.Background(), testConfig(failing.URL), quietLogger())
	if !errors.Is(err, domain.ErrUnavailable) {
		t.Fatalf("missing table: err = %v, want ErrUnavailable", err)
	}
	if strings.Contains(err.Error(), "DB::Exception") {
		t.Error("ClickHouse response bodies must not leak into errors")
	}
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	for name, mutate := range map[string]func(*Config){
		"bad endpoint":     func(c *Config) { c.Endpoint = "ch:8123" },
		"credentials":      func(c *Config) { c.Endpoint = "http://u:p@ch:8123" },
		"bad table":        func(c *Config) { c.Table = "a.b" },
		"zero concurrency": func(c *Config) { c.MaxConcurrentQueries = 0 },
		"missing ca file":  func(c *Config) { c.Endpoint = "https://ch:8443"; c.TLSCAFile = "/nonexistent/ca.pem" },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig("http://127.0.0.1:1")
			mutate(&cfg)
			if _, err := New(context.Background(), cfg, quietLogger()); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestQuerySettingsAndParameterBinding(t *testing.T) {
	fake := &fakeClickHouse{respond: respondRows()}
	client := newTestClient(t, fake)
	repo := NewActivityRepository(client)

	hostile := "x' OR 1=1 --"
	from := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
	_, err := repo.ListActivities(context.Background(), domain.ActivityQuery{
		Tenant: "tenant-a",
		Filter: domain.ActivityFilter{ActorID: hostile, EventName: "loan.submit", Category: domain.CategoryBusinessState, From: &from},
		Order:  domain.Ascending,
		Limit:  11,
	})
	if err != nil {
		t.Fatal(err)
	}
	got := fake.last()

	if strings.Contains(got.sql, hostile) || strings.Contains(got.sql, "tenant-a") {
		t.Fatalf("request values must not appear in SQL text:\n%s", got.sql)
	}
	wantParams := map[string]string{
		"param_tenant_id":       "tenant-a",
		"param_actor_id":        hostile,
		"param_event_name":      "loan.submit",
		"param_event_type":      "com.observa.business_state",
		"param_window_from":     "2026-01-02 03:04:05.000000006",
		"param_row_limit":       "11",
		"readonly":              "2",
		"max_execution_time":    "2.000",
		"timeout_overflow_mode": "throw",
		"max_memory_usage":      "1048576",
		"max_rows_to_read":      "1000",
		"read_overflow_mode":    "throw",
		"wait_end_of_query":     "1",
		"cancel_http_readonly_queries_on_client_close": "1",
		"date_time_output_format":                      "iso",
		"log_comment":                                  "observa-query-service:list_activities",
	}
	for k, v := range wantParams {
		if got.params.Get(k) != v {
			t.Errorf("%s = %q, want %q", k, got.params.Get(k), v)
		}
	}
	for _, fragment := range []string{
		"tenant_id = {tenant_id:String}",
		"user_id = {actor_id:String}",
		"event_time >= {window_from:DateTime64(9, 'UTC')}",
		"ORDER BY event_time ASC, dedup_key ASC, version DESC",
		"LIMIT 1 BY dedup_key",
		"LIMIT {row_limit:UInt32}",
		// Actor-scoped pages choose their keys before reading event_json.
		"AND dedup_key IN (\n  SELECT dedup_key\n  FROM observa.normalized_events",
	} {
		if !strings.Contains(got.sql, fragment) {
			t.Errorf("sql missing %q:\n%s", fragment, got.sql)
		}
	}
	if strings.Contains(got.sql, "SELECT *") || strings.Contains(got.sql, "\n    event_json") {
		t.Error("activity query must select explicit columns, not the raw event")
	}
}

func TestActivityKeysetDirection(t *testing.T) {
	fake := &fakeClickHouse{respond: respondRows()}
	repo := NewActivityRepository(newTestClient(t, fake))
	after := domain.Position{Time: time.Unix(100, 5).UTC(), Key: "k"}

	for order, want := range map[domain.SortOrder]string{
		domain.Ascending:  "(event_time, dedup_key) > ({after_time:DateTime64(9, 'UTC')}, {after_key:String})",
		domain.Descending: "(event_time, dedup_key) < ({after_time:DateTime64(9, 'UTC')}, {after_key:String})",
	} {
		_, err := repo.ListActivities(context.Background(), domain.ActivityQuery{
			Tenant: "t", Filter: domain.ActivityFilter{SessionID: "s"}, Order: order, After: &after, Limit: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		got := fake.last()
		if !strings.Contains(got.sql, want) {
			t.Errorf("%s: sql missing %q", order, want)
		}
		if strings.Contains(got.sql, "dedup_key IN (") {
			t.Errorf("%s: session-scoped pages are read directly:\n%s", order, got.sql)
		}
		if got.params.Get("param_after_time") != "1970-01-01 00:01:40.000000005" || got.params.Get("param_after_key") != "k" {
			t.Errorf("%s: keyset params = %v", order, got.params)
		}
	}

	if _, err := repo.ListActivities(context.Background(), domain.ActivityQuery{Tenant: "t", Limit: 1}); err == nil {
		t.Error("an activity query without actor or session scope must be refused")
	}
}

func TestActivityRowMapping(t *testing.T) {
	full := `{"event_id":"e1","event_type":"com.observa.technical_signal","event_name":"api.call","outcome":"failed","event_subject":"loan/1","event_time":"2026-12-17T10:53:49.238000001Z","received_at":"2026-12-17T10:53:50Z","user_id":"u1","session_id":"s1","business_application_id":"app1","event_source":"urn:src","source_id":"src-1","request_id":"r1","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7","producer_version":"2.0","error_json":"{\"code\":\"E42\",\"category\":\"upstream\"}","attributes_json":"{\"screen\":\"review\"}","dedup_key":"abc"}`
	sparse := `{"event_id":"e2","event_type":"com.example.unknown","event_name":"page.view","outcome":"","event_subject":"","event_time":"2026-12-17T10:00:00Z","received_at":"2026-12-17T10:00:01Z","user_id":"","session_id":"","business_application_id":"","event_source":"urn:src","source_id":"src-1","request_id":"","trace_id":"","span_id":"","producer_version":null,"error_json":"","attributes_json":"","dedup_key":"def"}`
	fake := &fakeClickHouse{respond: respondRows(full, sparse)}
	repo := NewActivityRepository(newTestClient(t, fake))

	got, err := repo.ListActivities(context.Background(), domain.ActivityQuery{Tenant: "t", Filter: domain.ActivityFilter{ActorID: "u1"}, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("rows = %d", len(got))
	}
	a := got[0]
	if a.Category == nil || *a.Category != domain.CategoryTechnicalSignal || *a.Outcome != "failed" || *a.ApplicationID != "app1" {
		t.Errorf("full row mapped incorrectly: %+v", a)
	}
	if a.Error == nil || *a.Error.Code != "E42" || *a.Error.Category != "upstream" || a.Error.Message != nil {
		t.Errorf("error mapped incorrectly: %+v", a.Error)
	}
	if string(a.Attributes) != `{"screen":"review"}` || a.OccurredAt.Nanosecond() != 238000001 {
		t.Errorf("attributes/time mapped incorrectly: %s %v", a.Attributes, a.OccurredAt)
	}
	if a.Position.Key != "abc" || !a.Position.Time.Equal(a.OccurredAt) {
		t.Errorf("position = %+v", a.Position)
	}

	b := got[1]
	for name, v := range map[string]*string{
		"outcome": b.Outcome, "subject": b.Subject, "actor": b.ActorID, "session": b.SessionID,
		"application": b.ApplicationID, "request": b.RequestID, "trace": b.TraceID, "span": b.SpanID,
		"producer_version": b.ProducerVersion,
	} {
		if v != nil {
			t.Errorf("absent %s must be nil, got %q", name, *v)
		}
	}
	if b.Category != nil || b.Error != nil || b.Attributes != nil {
		t.Errorf("absent category/error/attributes must be nil: %+v", b)
	}
}

func TestSessionAndActorQueries(t *testing.T) {
	fake := &fakeClickHouse{}
	client := newTestClient(t, fake)
	sessions := NewSessionRepository(client)
	actors := NewActorRepository(client)
	window := &domain.TimeWindow{From: time.Unix(0, 0).UTC(), To: time.Unix(3600, 0).UTC()}
	after := domain.Position{Time: time.Unix(10, 0).UTC(), Key: "s9"}

	fake.respond = respondRows(`{"session_id":"s1","latest_actor_id":"","actor_count":0,"actor_ids":null,"source_applications":[],"application_ids":null,"started_at":"2026-12-17T10:00:00Z","last_activity_at":"2026-12-17T10:05:00Z","latest_event_at":"2026-12-17T11:00:00Z","activity_count":3,"failure_count":1}`)
	got, err := sessions.ListSessions(context.Background(), domain.SessionListQuery{
		Tenant: "t", Window: window, ActorID: "u1", SourceApplication: "urn:a", Status: domain.SessionActive,
		ActiveSince: time.Unix(5, 0), Sort: domain.SessionSortStartedAt, Order: domain.Descending, After: &after, Limit: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ActorID != nil || got[0].ApplicationIDs == nil || got[0].ActorIDs == nil || got[0].FailureCount != 1 ||
		!got[0].LatestEventAt.Equal(time.Date(2026, 12, 17, 11, 0, 0, 0, time.UTC)) {
		t.Errorf("session row mapped incorrectly: %+v", got)
	}
	sql := fake.last().sql
	for _, fragment := range []string{
		"session_id != ''",
		"session_id IN (SELECT session_id FROM observa.normalized_events WHERE tenant_id = {tenant_id:String} AND user_id = {actor_id:String}",
		"GROUP BY session_id",
		"countIf(event_source = {source_application:String}) > 0",
		// With a window, status is evaluated over all of a session's events.
		"session_id IN (SELECT session_id FROM observa.normalized_events WHERE tenant_id = {tenant_id:String} AND session_id != '' AND event_time > {active_since:DateTime64(9, 'UTC')})",
		"max(event_time) AS latest_event_at",
		"minIf(event_time, (event_time >= {window_from:DateTime64(9, 'UTC')} AND event_time < {window_to:DateTime64(9, 'UTC')})) AS started_at",
		"groupArraySortedDistinctIf(10)(user_id, user_id != '' AND (event_time >= {window_from:",
		// Ties on event_time are broken like the activity timeline.
		"argMaxIf(user_id, (event_time, dedup_key), user_id != '' AND (event_time >= {window_from:",
		// Two phases: rank cheaply, then aggregate the page's sessions.
		"(min(event_time), session_id) < ({after_time:DateTime64(9, 'UTC')}, {after_key:String})",
		"ORDER BY min(event_time) DESC, session_id DESC",
		"ORDER BY started_at DESC, session_id DESC",
	} {
		if !strings.Contains(sql, fragment) {
			t.Errorf("session sql missing %q:\n%s", fragment, sql)
		}
	}

	// Without a window the ranking phase sees every event of each session.
	fake.respond = respondRows()
	if _, err := sessions.ListSessions(context.Background(), domain.SessionListQuery{
		Tenant: "t", ActorID: "u1", Status: domain.SessionInactive, ActiveSince: time.Unix(5, 0),
		Sort: domain.SessionSortLastActivityAt, Order: domain.Ascending, Limit: 3,
	}); err != nil {
		t.Fatal(err)
	}
	sql = fake.last().sql
	for _, fragment := range []string{"max(event_time) <= {active_since:DateTime64(9, 'UTC')}", "ORDER BY last_activity_at ASC, session_id ASC", "uniqExact(dedup_key) AS activity_count"} {
		if !strings.Contains(sql, fragment) {
			t.Errorf("unwindowed session sql missing %q:\n%s", fragment, sql)
		}
	}
	if strings.Contains(sql, "window_from") || strings.Contains(sql, "NOT IN") {
		t.Errorf("unwindowed listing must not reference a window or the active set:\n%s", sql)
	}

	fake.respond = respondRows(`{"latest_actor_id":"","actor_count":0,"source_applications":[],"application_ids":[],"started_at":"1970-01-01T00:00:00Z","last_activity_at":"1970-01-01T00:00:00Z","source_ids":[],"activity_count":0}`)
	if _, err := sessions.GetSession(context.Background(), "t", "missing"); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("empty session aggregate: err = %v, want ErrNotFound", err)
	}

	fake.respond = respondRows(`{"activity_count":0,"first_activity_at":"1970-01-01T00:00:00Z","last_activity_at":"1970-01-01T00:00:00Z","latest_session_id":"","source_applications":[]}`)
	if _, err := actors.GetActor(context.Background(), "t", "missing"); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("empty actor aggregate: err = %v, want ErrNotFound", err)
	}
	for _, fragment := range []string{
		"argMaxIf(session_id, (event_time, dedup_key), session_id != '') AS latest_session_id",
		"groupArraySortedDistinct(10)(event_source) AS source_applications",
	} {
		if !strings.Contains(fake.last().sql, fragment) {
			t.Errorf("actor detail sql missing %q:\n%s", fragment, fake.last().sql)
		}
	}
	if strings.Contains(fake.last().sql, "groupUniqArray") {
		t.Error("bounded lists must be deterministic (groupUniqArray keeps an arbitrary subset)")
	}

	fake.respond = respondRows()
	hasSessions := false
	if _, err := actors.ListActors(context.Background(), domain.ActorListQuery{
		Tenant: "t", Window: *window, ActorIDPrefix: "usr_", HasSessions: &hasSessions, Order: domain.Ascending, After: &after, Limit: 2,
	}); err != nil {
		t.Fatal(err)
	}
	sql = fake.last().sql
	for _, fragment := range []string{
		"user_id != ''",
		"startsWith(user_id, {actor_prefix:String})",
		"countIf(session_id != '') = 0",
		"(max(event_time), user_id) > ({after_time:DateTime64(9, 'UTC')}, {after_key:String})",
		"ORDER BY max(event_time) ASC, user_id ASC",
		"AND user_id IN (",
		"ORDER BY last_activity_at ASC, user_id ASC",
	} {
		if !strings.Contains(sql, fragment) {
			t.Errorf("actor sql missing %q:\n%s", fragment, sql)
		}
	}
}

func TestErrorClassification(t *testing.T) {
	cases := []struct {
		status, code int
		want         error
	}{
		{http.StatusRequestTimeout, 159, domain.ErrTimeout},
		{http.StatusInternalServerError, 241, domain.ErrQueryTooBroad},
		{http.StatusInternalServerError, 158, domain.ErrQueryTooBroad},
		{http.StatusInternalServerError, 202, domain.ErrOverloaded},
		{http.StatusForbidden, 516, domain.ErrUnavailable},
		{http.StatusNotFound, 60, domain.ErrUnavailable},
		{http.StatusServiceUnavailable, 0, domain.ErrUnavailable},
		{http.StatusBadRequest, 62, errQueryFailed},
		{http.StatusInternalServerError, 0, errQueryFailed},
	}
	for _, tc := range cases {
		if got := classify(tc.status, tc.code); got != tc.want {
			t.Errorf("classify(%d, %d) = %v, want %v", tc.status, tc.code, got, tc.want)
		}
	}

	fake := &fakeClickHouse{respond: func(w http.ResponseWriter, _ *http.Request, _ string) {
		w.Header().Set("X-ClickHouse-Exception-Code", "241")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "Code: 241. DB::Exception: Memory limit exceeded while reading tenant-a data")
	}}
	repo := NewActivityRepository(newTestClient(t, fake))
	_, err := repo.ListActivities(context.Background(), domain.ActivityQuery{Tenant: "t", Filter: domain.ActivityFilter{ActorID: "a"}, Limit: 1})
	var qerr *QueryError
	if !errors.As(err, &qerr) || !errors.Is(err, domain.ErrQueryTooBroad) || qerr.Code != 241 {
		t.Fatalf("err = %v", err)
	}
	if strings.Contains(err.Error(), "tenant-a") || strings.Contains(err.Error(), "DB::Exception") {
		t.Error("error text must not include the ClickHouse response body")
	}
}

func TestMalformedResponseIsQueryFailure(t *testing.T) {
	fake := &fakeClickHouse{respond: respondRows(`{"event_id": 5`)}
	repo := NewActivityRepository(newTestClient(t, fake))
	_, err := repo.ListActivities(context.Background(), domain.ActivityQuery{Tenant: "t", Filter: domain.ActivityFilter{ActorID: "a"}, Limit: 1})
	if !errors.Is(err, errQueryFailed) {
		t.Fatalf("err = %v, want errQueryFailed", err)
	}
}

func TestOversizedResponseIsRejected(t *testing.T) {
	fake := &fakeClickHouse{respond: func(w http.ResponseWriter, _ *http.Request, _ string) {
		line := `{"activity_count":1,"padding":"` + strings.Repeat("x", 1<<20) + `"}` + "\n"
		for written := 0; written <= maxResponseBytes; written += len(line) {
			if _, err := io.WriteString(w, line); err != nil {
				return
			}
		}
	}}
	// Streaming 32 MiB is slow under -race; the deadline is not under test here.
	client := newTestClient(t, fake, func(c *Config) { c.QueryTimeout = time.Minute })
	_, err := query[struct{}](context.Background(), client, statement{op: "oversized", sql: "SELECT 1"})
	if !errors.Is(err, domain.ErrQueryTooBroad) {
		t.Fatalf("err = %v, want ErrQueryTooBroad", err)
	}
}

func TestDeadlineCancellationAndUnavailable(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	fake := &fakeClickHouse{respond: func(w http.ResponseWriter, r *http.Request, _ string) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}}
	repo := NewActivityRepository(newTestClient(t, fake))
	q := domain.ActivityQuery{Tenant: "t", Filter: domain.ActivityFilter{ActorID: "a"}, Limit: 1}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := repo.ListActivities(ctx, q); !errors.Is(err, domain.ErrTimeout) {
		t.Errorf("deadline: err = %v, want ErrTimeout", err)
	}

	ctx, cancel = context.WithCancel(context.Background())
	time.AfterFunc(30*time.Millisecond, cancel)
	if _, err := repo.ListActivities(ctx, q); !errors.Is(err, context.Canceled) {
		t.Errorf("cancel: err = %v, want context.Canceled", err)
	}

	// A closed listener: connection refused.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	cfg := testConfig("http://" + addr)
	if _, err := New(context.Background(), cfg, quietLogger()); !errors.Is(err, domain.ErrUnavailable) {
		t.Errorf("unreachable: err = %v, want ErrUnavailable", err)
	}
}

func TestConcurrencyLimit(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	fake := &fakeClickHouse{respond: func(w http.ResponseWriter, r *http.Request, _ string) {
		entered <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}}
	client := newTestClient(t, fake, func(c *Config) { c.MaxConcurrentQueries = 1; c.QueueTimeout = 30 * time.Millisecond })
	repo := NewActivityRepository(client)
	q := domain.ActivityQuery{Tenant: "t", Filter: domain.ActivityFilter{ActorID: "a"}, Limit: 1}

	done := make(chan error, 1)
	go func() {
		_, err := repo.ListActivities(context.Background(), q)
		done <- err
	}()
	<-entered

	if _, err := repo.ListActivities(context.Background(), q); !errors.Is(err, domain.ErrOverloaded) {
		t.Errorf("second query: err = %v, want ErrOverloaded", err)
	}
	// Readiness is not subject to the query limit.
	if err := client.Ready(context.Background()); err != nil {
		t.Errorf("readiness while saturated: %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Errorf("first query: %v", err)
	}
	// The slot is released after the first query finishes.
	fake.mu.Lock()
	fake.respond = respondRows()
	fake.mu.Unlock()
	if _, err := repo.ListActivities(context.Background(), q); err != nil {
		t.Errorf("query after release: %v", err)
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	client := newTestClient(t, &fakeClickHouse{})
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	var nilClient *Client
	if err := nilClient.Close(); err != nil {
		t.Fatal(err)
	}
}

// ClickHouse parses param_<name> values in its escaped text format. The
// client must escape them so that identifiers containing backslashes or
// control characters (all legal under the event contract) are bound
// exactly. TestIntegrationIdentifiersAreBoundExactly verifies this against
// a real server.
func TestParameterValuesAreEscaped(t *testing.T) {
	fake := &fakeClickHouse{respond: respondRows()}
	repo := NewActivityRepository(newTestClient(t, fake))
	actor := "CORP\\tsmith\tx\ny\rz\x00\\N"
	if _, err := repo.ListActivities(context.Background(), domain.ActivityQuery{
		Tenant: "t", Filter: domain.ActivityFilter{ActorID: actor}, Limit: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if got, want := fake.last().params.Get("param_actor_id"), `CORP\\tsmith\tx\ny\rz\0\\N`; got != want {
		t.Errorf("param_actor_id = %q, want %q", got, want)
	}
	if got := fake.last().params.Get("param_tenant_id"); got != "t" {
		t.Errorf("plain values must be unchanged: %q", got)
	}
}
