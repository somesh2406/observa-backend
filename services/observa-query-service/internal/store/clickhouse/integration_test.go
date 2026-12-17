package clickhouse

// Integration tests against a real ClickHouse server.
//
// They run only when OBSERVA_QUERY_IT_CLICKHOUSE_ENDPOINT is set, e.g.
//
//	OBSERVA_QUERY_IT_CLICKHOUSE_ENDPOINT=http://127.0.0.1:8123 \
//	OBSERVA_QUERY_IT_CLICKHOUSE_USER=observa \
//	OBSERVA_QUERY_IT_CLICKHOUSE_PASSWORD=... go test ./internal/store/clickhouse/ -run Integration
//
// Each run creates its own database (observa_query_it_<random>), builds the
// table from the repository's DDL (deploy/local/clickhouse/
// 001-normalized-events.sql, read-only), inserts fixtures, and drops the
// database afterwards. Existing databases are never read or modified.

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
	"github.com/observa-platform/observa/services/observa-query-service/internal/service"
)

type itEnv struct {
	endpoint, user, password, database string
	client                             *Client
	now                                time.Time
}

func integrationEnv(t *testing.T) *itEnv {
	t.Helper()
	endpoint := os.Getenv("OBSERVA_QUERY_IT_CLICKHOUSE_ENDPOINT")
	if endpoint == "" {
		t.Skip("set OBSERVA_QUERY_IT_CLICKHOUSE_ENDPOINT to run ClickHouse integration tests")
	}
	var suffix [6]byte
	_, _ = rand.Read(suffix[:])
	env := &itEnv{
		endpoint: endpoint,
		user:     os.Getenv("OBSERVA_QUERY_IT_CLICKHOUSE_USER"),
		password: os.Getenv("OBSERVA_QUERY_IT_CLICKHOUSE_PASSWORD"),
		database: "observa_query_it_" + hex.EncodeToString(suffix[:]),
		now:      time.Now().UTC().Truncate(time.Millisecond),
	}

	ddl, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "..", "deploy", "local", "clickhouse", "001-normalized-events.sql"))
	if err != nil {
		t.Fatalf("read repository DDL: %v", err)
	}
	create := regexp.MustCompile(`(?s)CREATE TABLE IF NOT EXISTS observa\.normalized_events.*?;`).Find(ddl)
	if create == nil {
		t.Fatal("CREATE TABLE statement not found in repository DDL")
	}
	statement := strings.Replace(strings.TrimSuffix(string(create), ";"),
		"observa.normalized_events", env.database+".normalized_events", 1)

	env.exec(t, "CREATE DATABASE "+env.database, nil)
	t.Cleanup(func() { env.exec(t, "DROP DATABASE IF EXISTS "+env.database, nil) })
	env.exec(t, statement, nil)
	env.insert(t, fixtures(env.now))

	client, err := New(context.Background(), Config{
		Endpoint: endpoint, Database: env.database, Table: "normalized_events",
		Username: env.user, Password: env.password,
		DialTimeout: 3 * time.Second, QueryTimeout: 10 * time.Second,
		MaxOpenConnections: 4, MaxIdleConnections: 2, IdleConnectionTimeout: time.Minute,
		MaxConcurrentQueries: 4, QueueTimeout: time.Second, MaxMemoryUsageBytes: 1 << 30,
	}, quietLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	env.client = client
	return env
}

// exec runs an administrative statement with the test credentials. It is
// used only for the test's own database.
func (e *itEnv) exec(t *testing.T, sql string, body []byte) {
	t.Helper()
	target := strings.TrimRight(e.endpoint, "/") + "/?query=" + url.QueryEscape(sql)
	req, _ := http.NewRequest(http.MethodPost, target, bytes.NewReader(body))
	if e.user != "" {
		req.SetBasicAuth(e.user, e.password)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		t.Fatalf("exec %q: HTTP %d: %s", strings.SplitN(sql, "\n", 2)[0], resp.StatusCode, msg)
	}
}

type fixture struct {
	tenant, eventID, eventType, eventName, outcome string
	user, session, application, source, errorJSON  string
	at                                             time.Time
	duplicate                                      bool
}

func (e *itEnv) insert(t *testing.T, rows []fixture) {
	t.Helper()
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	for _, f := range rows {
		copies := 1
		if f.duplicate {
			copies = 2 // a replayed event: same dedup_key, later received_at
		}
		for c := 0; c < copies; c++ {
			received := f.at.Add(time.Duration(c+1) * time.Second)
			source := f.source
			if source == "" {
				source = "urn:observa:application:web"
			}
			data := map[string]any{"event_name": f.eventName, "attributes": map[string]any{"screen": "s-" + f.eventID}}
			if f.errorJSON != "" {
				data["error"] = json.RawMessage(f.errorJSON)
			}
			eventJSON, _ := json.Marshal(map[string]any{"id": f.eventID, "source": source, "data": data})
			digest := sha256.Sum256([]byte(f.tenant + "\x00src-1\x00" + source + "\x00" + f.eventID))
			_ = enc.Encode(map[string]any{
				"tenant_id": f.tenant, "source_id": "src-1", "ingestion_id": fmt.Sprintf("ing-%s-%d", f.eventID, c),
				"event_id": f.eventID, "event_source": source, "event_type": "com.observa." + f.eventType,
				"event_name": f.eventName, "outcome": f.outcome, "user_id": f.user, "session_id": f.session,
				"business_application_id": f.application,
				"event_time":              f.at.Format("2006-01-02 15:04:05.000000000"),
				"received_at":             received.Format("2006-01-02 15:04:05.000000000"),
				"kafka_topic":             "observa.events.v1", "event_json": string(eventJSON),
				"dedup_key": hex.EncodeToString(digest[:]), "contract_version": "1",
				"version": received.UnixNano(),
			})
		}
	}
	e.exec(t, "INSERT INTO "+e.database+".normalized_events FORMAT JSONEachRow", body.Bytes())
}

// fixtures: tenant-a has actors u1, u2, u3 and sessions s1-s4; tenant-b
// reuses the identifiers u1 and s1 to prove isolation.
func fixtures(now time.Time) []fixture {
	day := now.Add(-24 * time.Hour)
	rows := []fixture{
		// s1: starts anonymously, then u1 logs in; active (last event 5m ago).
		{tenant: "tenant-a", eventID: "a1", eventType: "user_action", eventName: "page.view", session: "s1", at: now.Add(-20 * time.Minute)},
		{tenant: "tenant-a", eventID: "a2", eventType: "business_state", eventName: "auth.login_succeeded", outcome: "succeeded", user: "u1", session: "s1", at: now.Add(-15 * time.Minute)},
		{tenant: "tenant-a", eventID: "a3", eventType: "business_state", eventName: "loan.submit", outcome: "failed", user: "u1", session: "s1", application: "app-1", errorJSON: `{"code":"E42","message":"declined"}`, at: now.Add(-10 * time.Minute), duplicate: true},
		{tenant: "tenant-a", eventID: "a4", eventType: "technical_signal", eventName: "api.call", outcome: "unknown", user: "u1", session: "s1", at: now.Add(-5 * time.Minute)},
		// s2: u1, yesterday, other source application.
		{tenant: "tenant-a", eventID: "b1", eventType: "user_action", eventName: "page.view", user: "u1", session: "s2", source: "urn:observa:application:mobile", at: day},
		{tenant: "tenant-a", eventID: "b2", eventType: "user_action", eventName: "button.click", user: "u1", session: "s2", source: "urn:observa:application:mobile", at: day.Add(time.Minute)},
		// u1 event without a session.
		{tenant: "tenant-a", eventID: "c1", eventType: "technical_signal", eventName: "token.refresh", user: "u1", at: now.Add(-2 * time.Hour)},
		// s3: u2, one event, 3 hours ago.
		{tenant: "tenant-a", eventID: "d1", eventType: "user_action", eventName: "page.view", user: "u2", session: "s3", at: now.Add(-3 * time.Hour)},
		// tenant-b reuses u1 and s1.
		{tenant: "tenant-b", eventID: "x1", eventType: "user_action", eventName: "page.view", user: "u1", session: "s1", at: now.Add(-time.Minute)},
	}
	// s4: u3, seven events, three sharing one timestamp, for pagination.
	base := now.Add(-6 * time.Hour)
	for i, offset := range []time.Duration{0, time.Second, 2 * time.Second, 2 * time.Second, 2 * time.Second, 3 * time.Second, 4 * time.Second} {
		rows = append(rows, fixture{tenant: "tenant-a", eventID: fmt.Sprintf("p%d", i), eventType: "user_action", eventName: "page.view", user: "u3", session: "s4", at: base.Add(offset), duplicate: i == 3})
	}
	return rows
}

func (e *itEnv) services() (*service.ActorService, *service.SessionService) {
	opts := service.Options{
		DefaultLimit: 50, MaxLimit: 200,
		DefaultTimeRange: 7 * 24 * time.Hour, MaxTimeRange: 31 * 24 * time.Hour,
		SessionInactivity: 30 * time.Minute,
		Now:               func() time.Time { return e.now },
	}
	activities := NewActivityRepository(e.client)
	sessions := NewSessionRepository(e.client)
	actors := NewActorRepository(e.client)
	return service.NewActorService(actors, sessions, activities, opts), service.NewSessionService(sessions, activities, opts)
}

func ids[T any](items []T, id func(T) string) string {
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, id(item))
	}
	return strings.Join(out, ",")
}

func eventIDs(items []domain.Activity) string {
	return ids(items, func(a domain.Activity) string { return a.EventID })
}

func TestIntegrationSessionJourney(t *testing.T) {
	env := integrationEnv(t)
	_, sessions := env.services()
	ctx := domain.WithTenant(context.Background(), "tenant-a")

	page, err := sessions.ListSessionActivities(ctx, "s1", service.ActivityParams{})
	if err != nil {
		t.Fatal(err)
	}
	if got := eventIDs(page.Data); got != "a1,a2,a3,a4" {
		t.Fatalf("chronological journey = %s (the duplicated a3 must appear once)", got)
	}
	anonymous, failed := page.Data[0], page.Data[2]
	if anonymous.ActorID != nil || anonymous.Outcome != nil || anonymous.ApplicationID != nil {
		t.Errorf("absent fields must be null: %+v", anonymous)
	}
	if *failed.Outcome != "failed" || *failed.ApplicationID != "app-1" || failed.Error == nil || *failed.Error.Code != "E42" {
		t.Errorf("failure event = %+v", failed)
	}
	if string(failed.Attributes) != `{"screen":"s-a3"}` {
		t.Errorf("attributes = %s", failed.Attributes)
	}

	filtered, err := sessions.ListSessionActivities(ctx, "s1", service.ActivityParams{Category: "business_state"})
	if err != nil || eventIDs(filtered.Data) != "a2,a3" {
		t.Errorf("category filter = %s, %v", eventIDs(filtered.Data), err)
	}
	filtered, err = sessions.ListSessionActivities(ctx, "s1", service.ActivityParams{Outcome: "failed"})
	if err != nil || eventIDs(filtered.Data) != "a3" {
		t.Errorf("outcome filter = %s, %v", eventIDs(filtered.Data), err)
	}
	from, to := env.now.Add(-16*time.Minute), env.now.Add(-5*time.Minute)
	filtered, err = sessions.ListSessionActivities(ctx, "s1", service.ActivityParams{TimeParams: service.TimeParams{From: &from, To: &to}})
	if err != nil || eventIDs(filtered.Data) != "a2,a3" {
		t.Errorf("time filter [from, to) = %s, %v", eventIDs(filtered.Data), err)
	}

	detail, err := sessions.GetSession(ctx, "s1")
	if err != nil {
		t.Fatal(err)
	}
	s := detail.ActivitySummary
	if s.ActivityCount != 4 || s.FailureCount != 1 || s.OutcomeCounts.Unspecified != 1 || s.OutcomeCounts.Unknown != 1 ||
		s.CategoryCounts.BusinessState != 2 || s.CategoryCounts.TechnicalSignal != 1 {
		t.Errorf("session summary = %+v", s)
	}
	if detail.Session.ActorID == nil || *detail.Session.ActorID != "u1" || detail.Session.ActorCount != 1 ||
		detail.Session.Status != domain.SessionActive || strings.Join(detail.Session.ApplicationIDs, ",") != "app-1" {
		t.Errorf("session info = %+v", detail.Session)
	}
	if detail.TimeBoundaries.DurationMS != 15*60*1000 {
		t.Errorf("duration = %d", detail.TimeBoundaries.DurationMS)
	}

	if _, err := sessions.GetSession(ctx, "no-such-session"); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("missing session: %v", err)
	}
	empty, err := sessions.ListSessionActivities(ctx, "no-such-session", service.ActivityParams{})
	if err != nil || len(empty.Data) != 0 || empty.Pagination.HasMore {
		t.Errorf("empty result = %+v, %v", empty, err)
	}
}

func TestIntegrationPaginationIsStable(t *testing.T) {
	env := integrationEnv(t)
	_, sessions := env.services()
	ctx := domain.WithTenant(context.Background(), "tenant-a")

	for _, order := range []string{"asc", "desc"} {
		for _, size := range []int{1, 2, 3, 7, 8} {
			var seen []string
			cursor := ""
			for pages := 0; ; pages++ {
				if pages > 10 {
					t.Fatal("pagination did not terminate")
				}
				page, err := sessions.ListSessionActivities(ctx, "s4", service.ActivityParams{PageParams: service.PageParams{Limit: size, Order: order, Cursor: cursor}})
				if err != nil {
					t.Fatal(err)
				}
				for _, a := range page.Data {
					seen = append(seen, a.EventID)
				}
				if !page.Pagination.HasMore {
					break
				}
				cursor = *page.Pagination.NextCursor
			}
			if len(seen) != 7 {
				t.Errorf("order %s size %d: saw %d events %v", order, size, len(seen), seen)
			}
			unique := map[string]bool{}
			for _, id := range seen {
				if unique[id] {
					t.Errorf("order %s size %d: duplicate %s", order, size, id)
				}
				unique[id] = true
			}
			if order == "asc" && (seen[0] != "p0" || seen[6] != "p6") || order == "desc" && (seen[0] != "p6" || seen[6] != "p0") {
				t.Errorf("order %s size %d: %v", order, size, seen)
			}
		}
	}
}

func TestIntegrationActorJourney(t *testing.T) {
	env := integrationEnv(t)
	actors, sessions := env.services()
	ctx := domain.WithTenant(context.Background(), "tenant-a")

	detail, err := actors.GetActor(ctx, "u1")
	if err != nil {
		t.Fatal(err)
	}
	if detail.ActivitySummary.ActivityCount != 6 || detail.ActivitySummary.FailureCount != 1 ||
		detail.SessionSummary.SessionCount != 2 || detail.SessionSummary.ActivitiesWithoutSession != 1 {
		t.Errorf("actor summary = %+v %+v", detail.ActivitySummary, detail.SessionSummary)
	}
	if detail.MostRecentActivity == nil || detail.MostRecentActivity.EventID != "a4" {
		t.Errorf("most recent activity = %+v", detail.MostRecentActivity)
	}
	if detail.CurrentSession == nil || detail.CurrentSession.SessionID != "s1" || detail.CurrentSession.ActivityCount != 4 {
		t.Errorf("current session = %+v", detail.CurrentSession)
	}
	if strings.Join(detail.Actor.SourceApplications, ",") != "urn:observa:application:mobile,urn:observa:application:web" {
		t.Errorf("source applications = %v", detail.Actor.SourceApplications)
	}

	acts, err := actors.ListActorActivities(ctx, "u1", service.ActivityParams{})
	if err != nil || eventIDs(acts.Data) != "a4,a3,a2,c1,b2,b1" {
		t.Errorf("actor activities (newest first) = %s, %v", eventIDs(acts.Data), err)
	}
	acts, err = actors.ListActorActivities(ctx, "u1", service.ActivityParams{SessionID: "s2"})
	if err != nil || eventIDs(acts.Data) != "b2,b1" {
		t.Errorf("actor activities in s2 = %s, %v", eventIDs(acts.Data), err)
	}
	acts, err = actors.ListActorActivities(ctx, "u1", service.ActivityParams{ApplicationID: "app-1"})
	if err != nil || eventIDs(acts.Data) != "a3" {
		t.Errorf("application filter = %s, %v", eventIDs(acts.Data), err)
	}

	actorSessions, err := sessions.ListActorSessions(ctx, "u1", service.SessionListParams{})
	if err != nil || ids(actorSessions.Data, func(s domain.SessionSummary) string { return s.SessionID }) != "s1,s2" {
		t.Fatalf("actor sessions = %+v, %v", actorSessions.Data, err)
	}
	if actorSessions.Data[0].ActivityCount != 4 {
		t.Errorf("actor session counts include the session's anonymous events: %+v", actorSessions.Data[0])
	}

	list, err := actors.ListActors(ctx, service.ActorListParams{})
	if err != nil || ids(list.Data, func(a domain.ActorSummary) string { return a.ActorID }) != "u1,u2,u3" {
		t.Errorf("actors by last activity = %+v, %v", list.Data, err)
	}
	withSessions := false
	list, err = actors.ListActors(ctx, service.ActorListParams{HasSessions: &withSessions})
	if err != nil || len(list.Data) != 0 {
		t.Errorf("actors without sessions = %+v, %v", list.Data, err)
	}
	list, err = actors.ListActors(ctx, service.ActorListParams{Query: "u2"})
	if err != nil || ids(list.Data, func(a domain.ActorSummary) string { return a.ActorID }) != "u2" {
		t.Errorf("actor search = %+v, %v", list.Data, err)
	}
	page1, err := actors.ListActors(ctx, service.ActorListParams{PageParams: service.PageParams{Limit: 2}})
	if err != nil || !page1.Pagination.HasMore {
		t.Fatalf("actor page 1 = %+v, %v", page1, err)
	}
	page2, err := actors.ListActors(ctx, service.ActorListParams{PageParams: service.PageParams{Limit: 2, Cursor: *page1.Pagination.NextCursor}})
	if err != nil || ids(page2.Data, func(a domain.ActorSummary) string { return a.ActorID }) != "u3" || page2.Pagination.HasMore {
		t.Errorf("actor page 2 = %+v, %v", page2, err)
	}

	if _, err := actors.GetActor(ctx, "nobody"); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("missing actor: %v", err)
	}
}

func TestIntegrationSessionListing(t *testing.T) {
	env := integrationEnv(t)
	_, sessions := env.services()
	ctx := domain.WithTenant(context.Background(), "tenant-a")
	sessionIDs := func(p domain.Page[domain.SessionSummary]) string {
		return ids(p.Data, func(s domain.SessionSummary) string { return s.SessionID })
	}

	all, err := sessions.ListSessions(ctx, service.SessionListParams{})
	if err != nil || sessionIDs(all) != "s1,s3,s4,s2" {
		t.Errorf("sessions by last activity = %s, %v", sessionIDs(all), err)
	}
	active, err := sessions.ListSessions(ctx, service.SessionListParams{Status: "active"})
	if err != nil || sessionIDs(active) != "s1" {
		t.Errorf("active sessions = %s, %v", sessionIDs(active), err)
	}
	inactive, err := sessions.ListSessions(ctx, service.SessionListParams{Status: "inactive", Sort: "started_at", PageParams: service.PageParams{Order: "asc"}})
	if err != nil || sessionIDs(inactive) != "s2,s4,s3" {
		t.Errorf("inactive sessions by start = %s, %v", sessionIDs(inactive), err)
	}
	mobile, err := sessions.ListSessions(ctx, service.SessionListParams{SourceApplication: "urn:observa:application:mobile"})
	if err != nil || sessionIDs(mobile) != "s2" {
		t.Errorf("source application filter = %s, %v", sessionIDs(mobile), err)
	}
	search, err := sessions.ListSessions(ctx, service.SessionListParams{Query: "s3"})
	if err != nil || sessionIDs(search) != "s3" {
		t.Errorf("session search = %s, %v", sessionIDs(search), err)
	}
	from := env.now.Add(-time.Hour)
	recent, err := sessions.ListSessions(ctx, service.SessionListParams{TimeParams: service.TimeParams{From: &from}})
	if err != nil || sessionIDs(recent) != "s1" {
		t.Errorf("time window = %s, %v", sessionIDs(recent), err)
	}
}

func TestIntegrationTenantIsolation(t *testing.T) {
	env := integrationEnv(t)
	actors, sessions := env.services()
	ctx := domain.WithTenant(context.Background(), "tenant-b")

	page, err := sessions.ListSessionActivities(ctx, "s1", service.ActivityParams{})
	if err != nil || eventIDs(page.Data) != "x1" {
		t.Errorf("tenant-b s1 = %s, %v", eventIDs(page.Data), err)
	}
	detail, err := actors.GetActor(ctx, "u1")
	if err != nil || detail.ActivitySummary.ActivityCount != 1 || detail.SessionSummary.SessionCount != 1 {
		t.Errorf("tenant-b u1 = %+v, %v", detail, err)
	}
	if _, err := sessions.GetSession(ctx, "s4"); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("another tenant's session must be not found: %v", err)
	}
	list, err := actors.ListActors(ctx, service.ActorListParams{})
	if err != nil || ids(list.Data, func(a domain.ActorSummary) string { return a.ActorID }) != "u1" {
		t.Errorf("tenant-b actors = %+v, %v", list.Data, err)
	}
	if _, err := sessions.ListSessions(domain.WithTenant(context.Background(), "tenant-c"), service.SessionListParams{}); err != nil {
		t.Errorf("unknown tenant must yield an empty page: %v", err)
	}
}

func TestIntegrationTimeoutAndCredentials(t *testing.T) {
	env := integrationEnv(t)

	slow, err := New(context.Background(), Config{
		Endpoint: env.endpoint, Database: env.database, Table: "normalized_events",
		Username: env.user, Password: env.password,
		DialTimeout: 3 * time.Second, QueryTimeout: 300 * time.Millisecond,
		MaxOpenConnections: 1, MaxIdleConnections: 1, MaxConcurrentQueries: 1,
	}, quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	_, err = query[map[string]any](context.Background(), slow, statement{op: "sleep", sql: "SELECT sleepEachRow(0.25) FROM numbers(4)"})
	if !errors.Is(err, domain.ErrTimeout) {
		t.Errorf("server-side timeout: err = %v, want ErrTimeout", err)
	}

	// readonly=2 must reject writes even when the credentials allow them.
	_, err = query[map[string]any](context.Background(), env.client, statement{op: "write", sql: "CREATE TABLE " + env.database + ".forbidden (a UInt8) ENGINE = Memory"})
	if err == nil {
		t.Error("write statements must be rejected by readonly=2")
	}

	_, err = New(context.Background(), Config{
		Endpoint: env.endpoint, Database: env.database, Table: "normalized_events",
		Username: env.user, Password: env.password + "-wrong",
		DialTimeout: 3 * time.Second, QueryTimeout: 2 * time.Second,
		MaxOpenConnections: 1, MaxIdleConnections: 1, MaxConcurrentQueries: 1,
	}, quietLogger())
	if !errors.Is(err, domain.ErrUnavailable) {
		t.Errorf("wrong password: err = %v, want ErrUnavailable", err)
	}
}
