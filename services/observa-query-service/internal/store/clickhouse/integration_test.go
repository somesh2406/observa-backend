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
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
	"github.com/observa-platform/observa/services/observa-query-service/internal/handler"
	"github.com/observa-platform/observa/services/observa-query-service/internal/router"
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

func (e *itEnv) dashboardService() *service.DashboardService {
	return service.NewDashboardService(NewDashboardRepository(e.client), service.Options{
		DefaultTimeRange: 7 * 24 * time.Hour, MaxTimeRange: 31 * 24 * time.Hour,
		Now: func() time.Time { return e.now },
	})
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
	if detail.MostRecentSession == nil || detail.MostRecentSession.SessionID != "s1" || detail.MostRecentSession.ActivityCount != 4 {
		t.Errorf("most recent session = %+v", detail.MostRecentSession)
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

// tenant-d holds fixtures for identifier binding, multi-actor sessions and
// status under a past window. It is separate so the expectations above
// stay unchanged.
//
//   - "long": anonymous at -2h, u-two at -90m, `CORP\tsmith` (a literal
//     backslash) at -1m. Ongoing, with several actors.
//   - " padded ": " spaced " at -3h. Surrounding whitespace is legal under
//     the event contract.
func tenantDFixtures(now time.Time) []fixture {
	return []fixture{
		{tenant: "tenant-d", eventID: "l1", eventType: "user_action", eventName: "page.view", session: "long", at: now.Add(-2 * time.Hour)},
		{tenant: "tenant-d", eventID: "l2", eventType: "user_action", eventName: "page.view", user: "u-two", session: "long", at: now.Add(-90 * time.Minute)},
		{tenant: "tenant-d", eventID: "l3", eventType: "business_state", eventName: "loan.submit", outcome: "succeeded", user: `CORP\tsmith`, session: "long", at: now.Add(-time.Minute)},
		{tenant: "tenant-d", eventID: "w1", eventType: "user_action", eventName: "page.view", user: " spaced ", session: " padded ", at: now.Add(-3 * time.Hour)},
	}
}

func TestIntegrationIdentifiersAreBoundExactly(t *testing.T) {
	env := integrationEnv(t)
	env.insert(t, tenantDFixtures(env.now))
	actors, sessions := env.services()
	ctx := domain.WithTenant(context.Background(), "tenant-d")

	// Without escaping, ClickHouse would bind `CORP\tsmith` as CORP<TAB>smith.
	detail, err := actors.GetActor(ctx, `CORP\tsmith`)
	if err != nil {
		t.Fatalf("actor with a backslash: %v", err)
	}
	if detail.ActivitySummary.ActivityCount != 1 || detail.MostRecentSession == nil || detail.MostRecentSession.SessionID != "long" {
		t.Errorf("actor detail = %+v", detail)
	}
	if _, err := actors.GetActor(ctx, "CORP\tsmith"); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("a real tab must not match the backslash identifier: %v", err)
	}
	acts, err := actors.ListActorActivities(ctx, `CORP\tsmith`, service.ActivityParams{})
	if err != nil || eventIDs(acts.Data) != "l3" || *acts.Data[0].ActorID != `CORP\tsmith` {
		t.Errorf("actor activities = %s, %v", eventIDs(acts.Data), err)
	}
	listed, err := sessions.ListActorSessions(ctx, `CORP\tsmith`, service.SessionListParams{})
	if err != nil || ids(listed.Data, func(s domain.SessionSummary) string { return s.SessionID }) != "long" {
		t.Errorf("actor sessions = %+v, %v", listed.Data, err)
	}

	// Identifiers with surrounding whitespace are listed, so they must also
	// be addressable.
	if _, err := actors.GetActor(ctx, " spaced "); err != nil {
		t.Errorf("whitespace-padded actor: %v", err)
	}
	if s, err := sessions.GetSession(ctx, " padded "); err != nil || s.Session.SessionID != " padded " {
		t.Errorf("whitespace-padded session: %+v, %v", s, err)
	}
}

func TestIntegrationMultiActorSessionAndPastWindowStatus(t *testing.T) {
	env := integrationEnv(t)
	env.insert(t, tenantDFixtures(env.now))
	_, sessions := env.services()
	ctx := domain.WithTenant(context.Background(), "tenant-d")

	detail, err := sessions.GetSession(ctx, "long")
	if err != nil {
		t.Fatal(err)
	}
	if detail.Session.ActorID == nil || *detail.Session.ActorID != `CORP\tsmith` || detail.Session.ActorCount != 2 ||
		strings.Join(detail.Session.ActorIDs, "|") != `CORP\tsmith|u-two` || detail.ActivitySummary.ActivityCount != 3 {
		t.Errorf("multi-actor session = %+v %+v", detail.Session, detail.ActivitySummary)
	}
	if detail.Session.Status != domain.SessionActive {
		t.Errorf("status = %s", detail.Session.Status)
	}

	// A window ending an hour ago sees only l1 and l2 (last at -90m). The
	// session is still ongoing (l3 at -1m), so it must be reported active.
	to := env.now.Add(-time.Hour)
	past := service.TimeParams{To: &to}
	page, err := sessions.ListSessions(ctx, service.SessionListParams{TimeParams: past})
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]domain.SessionSummary{}
	for _, s := range page.Data {
		byID[s.SessionID] = s
	}
	long, ok := byID["long"]
	if !ok || long.Status != domain.SessionActive {
		t.Fatalf("ongoing session in a past window must be active: %+v", page.Data)
	}
	if !long.LastActivityAt.Equal(env.now.Add(-90*time.Minute)) || long.ActivityCount != 2 || strings.Join(long.ActorIDs, ",") != "u-two" {
		t.Errorf("summary must stay window-scoped: %+v", long)
	}
	if byID[" padded "].Status != domain.SessionInactive {
		t.Errorf("idle session = %+v", byID[" padded "])
	}

	sessionIDs := func(p domain.Page[domain.SessionSummary]) string {
		return ids(p.Data, func(s domain.SessionSummary) string { return s.SessionID })
	}
	active, err := sessions.ListSessions(ctx, service.SessionListParams{TimeParams: past, Status: "active"})
	if err != nil || sessionIDs(active) != "long" {
		t.Errorf("active filter with a past window = %s, %v", sessionIDs(active), err)
	}
	inactive, err := sessions.ListSessions(ctx, service.SessionListParams{TimeParams: past, Status: "inactive"})
	if err != nil || sessionIDs(inactive) != " padded " {
		t.Errorf("inactive filter with a past window = %s, %v", sessionIDs(inactive), err)
	}
}

// TestIntegrationListingPaginationIsStable pages through every listing that
// uses the two-phase and late-materialized queries, with every page size,
// and compares the result with a single page.
func TestIntegrationListingPaginationIsStable(t *testing.T) {
	env := integrationEnv(t)
	actors, sessions := env.services()
	ctx := domain.WithTenant(context.Background(), "tenant-a")

	collect := func(t *testing.T, name string, fetch func(limit int, cursor string) ([]string, *string, error)) {
		t.Helper()
		want, next, err := fetch(200, "")
		if err != nil || next != nil {
			t.Fatalf("%s: single page: %v (next %v)", name, err, next)
		}
		for size := 1; size <= len(want); size++ {
			var got []string
			cursor := ""
			for pages := 0; ; pages++ {
				if pages > len(want)+1 {
					t.Fatalf("%s size %d: pagination did not terminate", name, size)
				}
				items, next, err := fetch(size, cursor)
				if err != nil {
					t.Fatalf("%s size %d: %v", name, size, err)
				}
				got = append(got, items...)
				if next == nil {
					break
				}
				cursor = *next
			}
			if strings.Join(got, ",") != strings.Join(want, ",") {
				t.Errorf("%s size %d: %v, want %v", name, size, got, want)
			}
		}
	}

	for _, order := range []string{"asc", "desc"} {
		collect(t, "actor activities "+order, func(limit int, cursor string) ([]string, *string, error) {
			p, err := actors.ListActorActivities(ctx, "u3", service.ActivityParams{PageParams: service.PageParams{Limit: limit, Cursor: cursor, Order: order}})
			return strings.Split(eventIDs(p.Data), ","), p.Pagination.NextCursor, err
		})
		collect(t, "actors "+order, func(limit int, cursor string) ([]string, *string, error) {
			p, err := actors.ListActors(ctx, service.ActorListParams{PageParams: service.PageParams{Limit: limit, Cursor: cursor, Order: order}})
			return strings.Split(ids(p.Data, func(a domain.ActorSummary) string { return a.ActorID }), ","), p.Pagination.NextCursor, err
		})
		for _, sort := range []string{"last_activity_at", "started_at"} {
			collect(t, "sessions "+sort+" "+order, func(limit int, cursor string) ([]string, *string, error) {
				p, err := sessions.ListSessions(ctx, service.SessionListParams{Sort: sort, PageParams: service.PageParams{Limit: limit, Cursor: cursor, Order: order}})
				return strings.Split(ids(p.Data, func(s domain.SessionSummary) string { return s.SessionID }), ","), p.Pagination.NextCursor, err
			})
		}
	}
	acts, err := actors.ListActorActivities(ctx, "u3", service.ActivityParams{})
	if err != nil || len(acts.Data) != 7 {
		t.Errorf("u3 has seven distinct events (one replayed): %s, %v", eventIDs(acts.Data), err)
	}
}

// TestIntegrationHTTPEndToEnd drives all eight endpoints through the real
// router, handlers, services and ClickHouse repositories.
func TestIntegrationHTTPEndToEnd(t *testing.T) {
	env := integrationEnv(t)
	env.insert(t, tenantDFixtures(env.now))
	actorService, sessionService := env.services()
	api := handler.New(actorService, sessionService, env.dashboardService(), quietLogger())
	h := router.New(router.Config{
		Logger: quietLogger(), RequestTimeout: 10 * time.Second, TenantHeader: "X-Observa-Tenant",
		TrustedProxies: []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")},
	}, api, env.client)

	get := func(target, tenant string) (int, map[string]any) {
		req := httptest.NewRequest(http.MethodGet, target, nil)
		req.Header.Set("X-Observa-Tenant", tenant)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("%s: body is not JSON: %s", target, rec.Body)
		}
		return rec.Code, body
	}
	count := func(body map[string]any) int { d, _ := body["data"].([]any); return len(d) }

	cases := []struct {
		target, tenant string
		status         int
		check          func(map[string]any) bool
	}{
		{"/api/v1/actors", "tenant-a", 200, func(b map[string]any) bool { return count(b) == 3 && b["window"] != nil }},
		{"/api/v1/actors/u1", "tenant-a", 200, func(b map[string]any) bool {
			s, _ := b["most_recent_session"].(map[string]any)
			_, legacy := b["current_session"]
			return s["session_id"] == "s1" && s["status"] == "active" && !legacy
		}},
		{"/api/v1/actors/u1/sessions", "tenant-a", 200, func(b map[string]any) bool { return count(b) == 2 }},
		{"/api/v1/actors/u1/activities?limit=2", "tenant-a", 200, func(b map[string]any) bool {
			p, _ := b["pagination"].(map[string]any)
			return count(b) == 2 && p["has_more"] == true && p["next_cursor"] != nil
		}},
		{"/api/v1/sessions?status=active", "tenant-a", 200, func(b map[string]any) bool { return count(b) == 1 }},
		{"/api/v1/sessions/s1", "tenant-a", 200, func(b map[string]any) bool {
			s, _ := b["session"].(map[string]any)
			ids, _ := s["actor_ids"].([]any)
			return len(ids) == 1 && ids[0] == "u1"
		}},
		{"/api/v1/sessions/s1/activities", "tenant-a", 200, func(b map[string]any) bool {
			d, _ := b["data"].([]any)
			first, _ := d[0].(map[string]any)
			return count(b) == 4 && first["actor_id"] == nil && first["event_name"] == "page.view"
		}},
		// Identifier with a backslash, percent-encoded in the path.
		{"/api/v1/actors/CORP%5Ctsmith/activities", "tenant-d", 200, func(b map[string]any) bool { return count(b) == 1 }},
		{"/api/v1/sessions/%20padded%20", "tenant-d", 200, func(b map[string]any) bool { return b["session"] != nil }},
		// Tenant scope: tenant-b cannot see tenant-a's s4.
		{"/api/v1/sessions/s4", "tenant-b", 404, func(b map[string]any) bool { return b["error"] != nil }},
		{"/api/v1/actors/nobody", "tenant-a", 404, func(b map[string]any) bool { return b["error"] != nil }},
		{"/api/v1/sessions?from=2026-01-02T00:00:00Z&to=2026-01-01T00:00:00Z", "tenant-a", 400, func(b map[string]any) bool { return b["error"] != nil }},
		{"/api/v1/sessions/s1/activities?cursor=bogus", "tenant-a", 400, func(b map[string]any) bool { return b["error"] != nil }},
		// Default window (7 days): tenant-a's 15 distinct events, 3 actors, 4 sessions.
		{"/api/v1/dashboard/overview", "tenant-a", 200, func(b map[string]any) bool {
			s, _ := b["summary"].(map[string]any)
			trend, _ := b["activity_trend"].([]any)
			return s["total_events"] == 15.0 && s["unique_actors"] == 3.0 && s["total_sessions"] == 4.0 &&
				s["failed_events"] == 1.0 && len(trend) == 8
		}},
		{"/api/v1/dashboard/overview?tenant_id=tenant-b", "tenant-a", 400, func(b map[string]any) bool { return b["error"] != nil }},
	}
	for _, tc := range cases {
		status, body := get(tc.target, tc.tenant)
		if status != tc.status || !tc.check(body) {
			t.Errorf("%s (%s): status %d body %v", tc.target, tc.tenant, status, body)
		}
	}

	if status, body := get("/health/ready", "tenant-a"); status != 200 || body["status"] != "ready" {
		t.Errorf("readiness against ClickHouse: %d %v", status, body)
	}
}

// fixtureDedupKey reproduces the dedup_key that insert writes, so tests
// can predict which of two simultaneous events sorts last.
func fixtureDedupKey(tenant, eventID string) string {
	digest := sha256.Sum256([]byte(tenant + "\x00src-1\x00urn:observa:application:web\x00" + eventID))
	return hex.EncodeToString(digest[:])
}

// TestIntegrationLatestValuesAreDeterministic covers events that share an
// event_time: "latest" values must follow (event_time, dedup_key), the
// timeline order, and bounded lists must not change between requests.
func TestIntegrationLatestValuesAreDeterministic(t *testing.T) {
	env := integrationEnv(t)
	tie := env.now.Add(-10 * time.Minute)
	rows := []fixture{
		// Session "tie": anonymous start, then two actors at the same instant.
		{tenant: "tenant-e", eventID: "t0", eventType: "user_action", eventName: "page.view", session: "tie", at: tie.Add(-time.Minute)},
		{tenant: "tenant-e", eventID: "t1", eventType: "user_action", eventName: "page.view", user: "ua", session: "tie", at: tie},
		{tenant: "tenant-e", eventID: "t2", eventType: "user_action", eventName: "page.view", user: "ub", session: "tie", at: tie},
		// Actor "both": its latest two events are in different sessions at the same instant.
		{tenant: "tenant-e", eventID: "s1", eventType: "user_action", eventName: "page.view", user: "both", session: "sa", at: tie},
		{tenant: "tenant-e", eventID: "s2", eventType: "user_action", eventName: "page.view", user: "both", session: "sb", at: tie, duplicate: true},
	}
	// Session "crowd": twelve actors, more than MaxListedValues.
	for i := 11; i >= 0; i-- {
		rows = append(rows, fixture{tenant: "tenant-e", eventID: fmt.Sprintf("c%02d", i), eventType: "user_action", eventName: "page.view",
			user: fmt.Sprintf("u%02d", i), session: "crowd", at: env.now.Add(-time.Duration(i+20) * time.Minute)})
	}
	env.insert(t, rows)
	actors, sessions := env.services()
	ctx := domain.WithTenant(context.Background(), "tenant-e")

	wantActor, wantSession := "ua", "sa"
	if fixtureDedupKey("tenant-e", "t2") > fixtureDedupKey("tenant-e", "t1") {
		wantActor = "ub"
	}
	if fixtureDedupKey("tenant-e", "s2") > fixtureDedupKey("tenant-e", "s1") {
		wantSession = "sb"
	}

	for i := 0; i < 5; i++ {
		detail, err := sessions.GetSession(ctx, "tie")
		if err != nil {
			t.Fatal(err)
		}
		if detail.Session.ActorID == nil || *detail.Session.ActorID != wantActor || detail.Session.ActorCount != 2 ||
			strings.Join(detail.Session.ActorIDs, ",") != "ua,ub" || detail.ActivitySummary.ActivityCount != 3 {
			t.Fatalf("tied session = %+v %+v, want latest actor %s", detail.Session, detail.ActivitySummary, wantActor)
		}
		timeline, err := sessions.ListSessionActivities(ctx, "tie", service.ActivityParams{PageParams: service.PageParams{Order: "desc", Limit: 1}})
		if err != nil || *timeline.Data[0].ActorID != wantActor {
			t.Fatalf("the latest actor must be the actor of the newest timeline event: %+v, %v", timeline.Data, err)
		}

		actor, err := actors.GetActor(ctx, "both")
		if err != nil {
			t.Fatal(err)
		}
		if actor.MostRecentSession == nil || actor.MostRecentSession.SessionID != wantSession ||
			actor.MostRecentActivity == nil || *actor.MostRecentActivity.SessionID != wantSession ||
			actor.ActivitySummary.ActivityCount != 2 || actor.SessionSummary.SessionCount != 2 {
			t.Fatalf("actor with tied sessions = %+v / %+v, want %s", actor.MostRecentSession, actor.MostRecentActivity, wantSession)
		}

		crowd, err := sessions.GetSession(ctx, "crowd")
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(crowd.Session.ActorIDs, ","); got != "u00,u01,u02,u03,u04,u05,u06,u07,u08,u09" || crowd.Session.ActorCount != 12 {
			t.Fatalf("truncated actor list = %s (count %d): must be the 10 smallest ids, with the full count", got, crowd.Session.ActorCount)
		}
		if *crowd.Session.ActorID != "u00" {
			t.Errorf("latest actor of crowd = %s", *crowd.Session.ActorID)
		}
		listed, err := sessions.ListSessions(ctx, service.SessionListParams{Query: "crowd"})
		if err != nil || len(listed.Data) != 1 || strings.Join(listed.Data[0].ActorIDs, ",") != strings.Join(crowd.Session.ActorIDs, ",") {
			t.Fatalf("listing and detail must show the same actor list: %+v, %v", listed.Data, err)
		}
	}
}

// TestIntegrationActorDetailMatchesListing checks that, over a window that
// covers all of an actor's events, the listing and the all-time detail
// report the same summary.
func TestIntegrationActorDetailMatchesListing(t *testing.T) {
	env := integrationEnv(t)
	actors, _ := env.services()
	ctx := domain.WithTenant(context.Background(), "tenant-a")
	from := env.now.Add(-30 * 24 * time.Hour)
	to := env.now.Add(time.Hour)

	list, err := actors.ListActors(ctx, service.ActorListParams{TimeParams: service.TimeParams{From: &from, To: &to}})
	if err != nil || len(list.Data) != 3 {
		t.Fatalf("actors = %+v, %v", list.Data, err)
	}
	for _, summary := range list.Data {
		detail, err := actors.GetActor(ctx, summary.ActorID)
		if err != nil {
			t.Fatal(err)
		}
		a, s := detail.ActivitySummary, detail.SessionSummary
		if !a.FirstActivityAt.Equal(summary.FirstActivityAt) || !a.LastActivityAt.Equal(summary.LastActivityAt) ||
			a.ActivityCount != summary.ActivityCount || a.FailureCount != summary.FailureCount || s.SessionCount != summary.SessionCount {
			t.Errorf("%s: listing %+v vs detail %+v %+v", summary.ActorID, summary, a, s)
		}
	}
}

// TestIntegrationDashboardOverview checks every dashboard metric against a
// hand-counted data set with identical replays, a replay whose content
// changed, events on both window edges, a day without events, and another
// tenant.
func TestIntegrationDashboardOverview(t *testing.T) {
	env := integrationEnv(t)
	at := func(day, hour, minute int) time.Time { return time.Date(2026, 3, day, hour, minute, 0, 0, time.UTC) }
	// Keep replays unmerged for the whole test (this test's own database only).
	env.exec(t, "SYSTEM STOP MERGES "+env.database+".normalized_events", nil)
	e1 := fixture{tenant: "tenant-dash", eventID: "e1", eventType: "user_action", eventName: "page.view", outcome: "succeeded", user: "u1", session: "s1", at: at(1, 10, 0)}
	env.insert(t, []fixture{
		// 2026-03-01
		e1,
		{tenant: "tenant-dash", eventID: "e2", eventType: "business_state", eventName: "loan.submit", outcome: "failed", user: "u1", session: "s1", at: at(1, 11, 0)},
		{tenant: "tenant-dash", eventID: "e3", eventType: "technical_signal", eventName: "api.call", session: "s2", at: at(1, 12, 0)},
		{tenant: "tenant-dash", eventID: "e5", eventType: "business_state", eventName: "loan.review", outcome: "failed", user: "u2", session: "s3", at: at(1, 23, 0)},
		// 2026-03-02: no events.
		// 2026-03-03
		{tenant: "tenant-dash", eventID: "e4", eventType: "user_action", eventName: "button.click", outcome: "denied", user: "u2", at: at(3, 9, 0)},
		// Outside [03-01, 03-04): to is exclusive, from is inclusive.
		{tenant: "tenant-dash", eventID: "e6", eventType: "user_action", eventName: "page.view", outcome: "failed", user: "u9", session: "s9", at: at(4, 0, 0)},
		{tenant: "tenant-dash", eventID: "e7", eventType: "user_action", eventName: "page.view", user: "u9", at: at(1, 0, 0).Add(-time.Nanosecond)},
		// Another tenant in the same window.
		{tenant: "tenant-other", eventID: "e1", eventType: "user_action", eventName: "page.view", outcome: "failed", user: "u1", session: "s1", at: at(1, 10, 0)},
	})
	// Replays arrive in a later insert, so they are stored in another part and
	// stay visible next to the original until a background merge. (Copies in
	// one insert block are already collapsed on insert.)
	env.insert(t, []fixture{
		// An identical replay of e1.
		e1,
		// e5 was first stored as a failure on 03-01; its replay (higher
		// version) moved it to 03-03 as a success. Only the replay is
		// canonical, so u2 must not appear on 03-01 and the failure must
		// not be counted.
		{tenant: "tenant-dash", eventID: "e5", eventType: "business_state", eventName: "loan.review", outcome: "succeeded", user: "u2", session: "s3", at: at(3, 10, 0)},
	})
	if got := env.count(t, "tenant-dash"); got != 9 {
		t.Fatalf("stored rows = %d, want 9 (both replays unmerged)", got)
	}
	svc := env.dashboardService()
	params := service.DashboardParams{TimeParams: service.TimeParams{From: ptrTime(at(1, 0, 0)), To: ptrTime(at(4, 0, 0))}}

	got, err := svc.Overview(domain.WithTenant(context.Background(), "tenant-dash"), params)
	if err != nil {
		t.Fatal(err)
	}
	if want := (domain.DashboardSummary{TotalEvents: 5, UniqueActors: 2, TotalSessions: 3, FailedEvents: 1, FailureRatePercent: 20}); got.Summary != want {
		t.Errorf("summary = %+v, want %+v", got.Summary, want)
	}
	if want := (domain.CategoryCounts{UserAction: 2, BusinessState: 2, TechnicalSignal: 1}); got.CategoryBreakdown != want {
		t.Errorf("categories = %+v, want %+v", got.CategoryBreakdown, want)
	}
	if want := (domain.OutcomeCounts{Succeeded: 2, Failed: 1, Denied: 1, Unspecified: 1}); got.OutcomeBreakdown != want {
		t.Errorf("outcomes = %+v, want %+v", got.OutcomeBreakdown, want)
	}
	wantTrend := []domain.DailyActivity{
		{Date: "2026-03-01", EventCount: 3, UniqueActorCount: 1, SessionCount: 2, FailedEventCount: 1},
		{Date: "2026-03-02"},
		{Date: "2026-03-03", EventCount: 2, UniqueActorCount: 1, SessionCount: 1},
	}
	if len(got.ActivityTrend) != len(wantTrend) {
		t.Fatalf("trend = %+v", got.ActivityTrend)
	}
	for i := range wantTrend {
		if got.ActivityTrend[i] != wantTrend[i] {
			t.Errorf("trend[%d] = %+v, want %+v", i, got.ActivityTrend[i], wantTrend[i])
		}
	}

	// The breakdowns and the trend partition the same distinct events.
	c, o := got.CategoryBreakdown, got.OutcomeBreakdown
	var trendEvents uint64
	for _, d := range got.ActivityTrend {
		trendEvents += d.EventCount
	}
	if total := got.Summary.TotalEvents; c.UserAction+c.BusinessState+c.TechnicalSignal != total ||
		o.Succeeded+o.Failed+o.Denied+o.Cancelled+o.Unknown+o.Unspecified != total || trendEvents != total {
		t.Errorf("breakdowns and trend must add up to %d: %+v %+v %d", total, c, o, trendEvents)
	}

	// Tenant isolation: the same identifiers in another tenant.
	other, err := svc.Overview(domain.WithTenant(context.Background(), "tenant-other"), params)
	if err != nil || other.Summary != (domain.DashboardSummary{TotalEvents: 1, UniqueActors: 1, TotalSessions: 1, FailedEvents: 1, FailureRatePercent: 100}) {
		t.Errorf("tenant-other = %+v, %v", other, err)
	}

	// A window without events: zero totals and zero-filled days.
	empty, err := svc.Overview(domain.WithTenant(context.Background(), "tenant-dash"), service.DashboardParams{
		TimeParams: service.TimeParams{From: ptrTime(at(10, 0, 0)), To: ptrTime(at(12, 0, 0))},
	})
	if err != nil || empty.Summary != (domain.DashboardSummary{}) || len(empty.ActivityTrend) != 2 ||
		empty.ActivityTrend[0] != (domain.DailyActivity{Date: "2026-03-10"}) || empty.OutcomeBreakdown != (domain.OutcomeCounts{}) {
		t.Errorf("empty window = %+v, %v", empty, err)
	}
}

func ptrTime(t time.Time) *time.Time { return &t }

// count returns the tenant's stored physical rows, duplicates included.
func (e *itEnv) count(t *testing.T, tenant string) int {
	t.Helper()
	rows, err := query[struct {
		N int `json:"n"`
	}](context.Background(), e.client, statement{
		op: "it_count", sql: "SELECT count() AS n FROM " + e.client.Table() + " WHERE tenant_id = {tenant_id:String}",
		params: map[string]string{"tenant_id": tenant},
	})
	if err != nil || len(rows) != 1 {
		t.Fatalf("count rows: %v", err)
	}
	return rows[0].N
}
