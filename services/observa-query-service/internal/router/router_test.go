package router

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
	"github.com/observa-platform/observa/services/observa-query-service/internal/handler"
	"github.com/observa-platform/observa/services/observa-query-service/internal/service"
)

const tenantHeader = "X-Observa-Tenant"

var now = time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)

// stubStore answers every store method; behaviour hooks simulate failures.
type stubStore struct {
	activities []domain.Activity
	found      bool // GetActor/GetSession return an aggregate instead of ErrNotFound
	fail       error
	block      bool // wait for the request context to end
	panicMsg   string
	tenants    []domain.TenantID
	// dashboard is returned by Overview; nil means a window without events.
	dashboard        *domain.DashboardAggregate
	dashboardQueries []domain.DashboardQuery
}

func (s *stubStore) wait(ctx context.Context, tenant domain.TenantID) error {
	s.tenants = append(s.tenants, tenant)
	if s.panicMsg != "" {
		panic(s.panicMsg)
	}
	if s.block {
		<-ctx.Done()
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return domain.ErrTimeout
		}
		return ctx.Err()
	}
	return s.fail
}

func (s *stubStore) ListActivities(ctx context.Context, q domain.ActivityQuery) ([]domain.Activity, error) {
	if err := s.wait(ctx, q.Tenant); err != nil {
		return nil, err
	}
	if q.Limit < len(s.activities) {
		return s.activities[:q.Limit], nil
	}
	return s.activities, nil
}

func (s *stubStore) ListSessions(ctx context.Context, q domain.SessionListQuery) ([]domain.SessionSummary, error) {
	return nil, s.wait(ctx, q.Tenant)
}

func (s *stubStore) GetSession(ctx context.Context, tenant domain.TenantID, id string) (*domain.SessionAggregate, error) {
	if err := s.wait(ctx, tenant); err != nil {
		return nil, err
	}
	if s.found {
		return &domain.SessionAggregate{Summary: domain.SessionSummary{
			SessionID: id, StartedAt: now.Add(-time.Hour), LastActivityAt: now.Add(-50 * time.Minute),
			LatestEventAt: now.Add(-50 * time.Minute), ActorIDs: []string{}, SourceApplications: []string{}, ApplicationIDs: []string{},
		}, SourceIDs: []string{}}, nil
	}
	return nil, domain.ErrNotFound
}

func (s *stubStore) ListActors(ctx context.Context, q domain.ActorListQuery) ([]domain.ActorSummary, error) {
	if err := s.wait(ctx, q.Tenant); err != nil {
		return nil, err
	}
	return []domain.ActorSummary{{ActorID: "u1", FirstActivityAt: now.Add(-time.Hour), LastActivityAt: now, ActivityCount: 3, SessionCount: 1}}, nil
}

func (s *stubStore) GetActor(ctx context.Context, tenant domain.TenantID, id string) (*domain.ActorAggregate, error) {
	if err := s.wait(ctx, tenant); err != nil {
		return nil, err
	}
	if s.found {
		return &domain.ActorAggregate{FirstActivityAt: now.Add(-time.Hour), LastActivityAt: now, LatestSessionID: "s1", SourceApplications: []string{}}, nil
	}
	return nil, domain.ErrNotFound
}

func (s *stubStore) Overview(ctx context.Context, q domain.DashboardQuery) (*domain.DashboardAggregate, error) {
	s.dashboardQueries = append(s.dashboardQueries, q)
	if err := s.wait(ctx, q.Tenant); err != nil {
		return nil, err
	}
	if s.dashboard != nil {
		return s.dashboard, nil
	}
	return &domain.DashboardAggregate{Days: []domain.DashboardDay{}}, nil
}

type readiness struct{ err error }

func (r readiness) Ready(context.Context) error { return r.err }

func newRouter(t *testing.T, store *stubStore, ready error, timeout time.Duration) (http.Handler, *bytes.Buffer) {
	t.Helper()
	logs := &bytes.Buffer{}
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	opts := service.Options{
		DefaultLimit: 2, MaxLimit: 10,
		DefaultTimeRange: 24 * time.Hour, MaxTimeRange: 7 * 24 * time.Hour,
		SessionInactivity: 30 * time.Minute,
		Now:               func() time.Time { return now },
	}
	api := handler.New(
		service.NewActorService(store, store, store, opts),
		service.NewSessionService(store, store, opts),
		service.NewDashboardService(store, opts),
		logger,
	)
	return New(Config{
		Logger:         logger,
		RequestTimeout: timeout,
		TenantHeader:   tenantHeader,
		TrustedProxies: []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")},
	}, api, readiness{err: ready}), logs
}

// do issues a request from a trusted peer (httptest uses 192.0.2.1).
func do(h http.Handler, target string, headers ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, target, nil)
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Add(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func errorCode(t *testing.T, rec *httptest.ResponseRecorder) handler.ErrorDetail {
	t.Helper()
	var body handler.ErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("error body is not JSON: %q", rec.Body.String())
	}
	return body.Error
}

func sampleActivities() []domain.Activity {
	category := domain.CategoryUserAction
	var out []domain.Activity
	for i, ts := range []time.Time{now.Add(-3 * time.Second), now.Add(-2 * time.Second), now.Add(-time.Second)} {
		out = append(out, domain.Activity{
			EventID: "e" + string(rune('1'+i)), EventType: "com.observa.user_action", Category: &category, EventName: "page.view",
			OccurredAt: ts, ReceivedAt: ts, SourceApplication: "urn:a", SourceID: "src",
			Attributes: json.RawMessage(`{"screen":"home"}`),
			Position:   domain.Position{Time: ts, Key: strings.Repeat(string(rune('a'+i)), 64)},
		})
	}
	return out
}

func TestSuccessfulResponseShape(t *testing.T) {
	store := &stubStore{activities: sampleActivities()}
	h, _ := newRouter(t, store, nil, time.Second)

	rec := do(h, "/api/v1/sessions/s1/activities", tenantHeader, "tenant-a", "X-Request-Id", "req-123")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body %s", rec.Code, rec.Body)
	}
	if rec.Header().Get("X-Request-Id") != "req-123" {
		t.Error("valid request id must be propagated")
	}
	for header, want := range map[string]string{
		"Content-Type": "application/json", "X-Content-Type-Options": "nosniff", "Cache-Control": "no-store", "Vary": tenantHeader,
	} {
		if rec.Header().Get(header) != want {
			t.Errorf("%s = %q, want %q", header, rec.Header().Get(header), want)
		}
	}

	var page struct {
		Data       []map[string]any `json:"data"`
		Pagination struct {
			NextCursor *string `json:"next_cursor"`
			HasMore    bool    `json:"has_more"`
			Limit      int     `json:"limit"`
		} `json:"pagination"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Data) != 2 || !page.Pagination.HasMore || page.Pagination.Limit != 2 || page.Pagination.NextCursor == nil {
		t.Errorf("pagination = %+v (rows %d)", page.Pagination, len(page.Data))
	}
	first := page.Data[0]
	if first["occurred_at"] != "2026-12-17T11:59:57Z" || first["category"] != "user_action" {
		t.Errorf("timestamps must be RFC 3339 UTC: %v", first)
	}
	for _, key := range []string{"outcome", "actor_id", "session_id", "trace_id", "error"} {
		if v, ok := first[key]; !ok || v != nil {
			t.Errorf("absent %s must be an explicit null, got %v (present %v)", key, v, ok)
		}
	}
	if _, ok := first["Position"]; ok {
		t.Error("internal keyset position must not be serialized")
	}
	if store.tenants[0] != "tenant-a" {
		t.Errorf("tenant = %q", store.tenants[0])
	}

	// Follow the cursor.
	rec = do(h, "/api/v1/sessions/s1/activities?cursor="+*page.Pagination.NextCursor, tenantHeader, "tenant-a")
	if rec.Code != http.StatusOK {
		t.Fatalf("cursor page status = %d body %s", rec.Code, rec.Body)
	}
}

func TestActorListAndWindow(t *testing.T) {
	h, _ := newRouter(t, &stubStore{}, nil, time.Second)
	rec := do(h, "/api/v1/actors?q=u&has_sessions=true&order=asc", tenantHeader, "tenant-a")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body %s", rec.Code, rec.Body)
	}
	var page map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &page)
	window, _ := page["window"].(map[string]any)
	if window["from"] != "2026-12-16T12:00:00Z" || window["to"] != "2026-12-17T12:00:00Z" {
		t.Errorf("window = %v", page["window"])
	}
}

func TestInvalidRequests(t *testing.T) {
	h, _ := newRouter(t, &stubStore{}, nil, time.Second)
	cases := map[string]struct {
		target string
		code   string
	}{
		"unknown parameter":              {"/api/v1/actors?screen=home", "invalid_parameter"},
		"repeated parameter":             {"/api/v1/actors?q=a&q=b", "invalid_parameter"},
		"empty parameter":                {"/api/v1/actors?q=", "invalid_parameter"},
		"non-numeric limit":              {"/api/v1/actors?limit=ten", "invalid_parameter"},
		"zero limit":                     {"/api/v1/actors?limit=0", "invalid_parameter"},
		"limit above max":                {"/api/v1/actors?limit=11", "invalid_parameter"},
		"bad timestamp":                  {"/api/v1/actors?from=yesterday", "invalid_parameter"},
		"bad boolean":                    {"/api/v1/actors?has_sessions=yes", "invalid_parameter"},
		"bad order":                      {"/api/v1/sessions?order=newest", "invalid_parameter"},
		"bad category":                   {"/api/v1/sessions/s1/activities?category=navigation", "invalid_parameter"},
		"session param on session route": {"/api/v1/sessions/s1/activities?session_id=s2", "invalid_parameter"},
		"actor param on actor route":     {"/api/v1/actors/u1/sessions?actor_id=u2", "invalid_parameter"},
		"params on detail":               {"/api/v1/sessions/s1?limit=5", "invalid_parameter"},
		"malformed cursor":               {"/api/v1/sessions/s1/activities?cursor=abc", "invalid_cursor"},
		"malformed query":                {"/api/v1/actors?q=%zz", "invalid_parameter"},
		"over-long id":                   {"/api/v1/actors/" + strings.Repeat("x", 129), "invalid_parameter"},
		"over-long session filter":       {"/api/v1/sessions?actor_id=" + strings.Repeat("x", 129), "invalid_parameter"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			rec := do(h, tc.target, tenantHeader, "tenant-a")
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d body %s", rec.Code, rec.Body)
			}
			if got := errorCode(t, rec); got.Code != tc.code || got.RequestID == "" {
				t.Errorf("error = %+v, want code %s", got, tc.code)
			}
		})
	}
}

func TestTenantBoundary(t *testing.T) {
	store := &stubStore{}
	h, logs := newRouter(t, store, nil, time.Second)

	rec := do(h, "/api/v1/sessions")
	if rec.Code != http.StatusUnauthorized || errorCode(t, rec).Code != "missing_tenant_identity" {
		t.Errorf("missing tenant: %d %s", rec.Code, rec.Body)
	}
	rec = do(h, "/api/v1/sessions", tenantHeader, "a", tenantHeader, "b")
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("ambiguous tenant: %d", rec.Code)
	}
	rec = do(h, "/api/v1/sessions", tenantHeader, "bad\x01tenant")
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("malformed tenant: %d", rec.Code)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/sessions", nil)
	req.RemoteAddr = "203.0.113.9:4000"
	req.Header.Set(tenantHeader, "tenant-a")
	untrusted := httptest.NewRecorder()
	h.ServeHTTP(untrusted, req)
	if untrusted.Code != http.StatusForbidden || errorCode(t, untrusted).Code != "untrusted_peer" {
		t.Errorf("untrusted peer: %d %s", untrusted.Code, untrusted.Body)
	}
	if len(store.tenants) != 0 {
		t.Error("rejected requests must not query the store")
	}

	// Health probes are outside the tenant scope.
	if rec := do(h, "/health/live"); rec.Code != http.StatusOK {
		t.Errorf("liveness: %d", rec.Code)
	}
	if !strings.Contains(logs.String(), `"route":"GET /api/v1/sessions"`) {
		t.Error("access log must record the route pattern")
	}
}

func TestNotFound(t *testing.T) {
	h, _ := newRouter(t, &stubStore{}, nil, time.Second)
	for _, target := range []string{"/api/v1/actors/u1", "/api/v1/sessions/s1"} {
		rec := do(h, target, tenantHeader, "tenant-a")
		if rec.Code != http.StatusNotFound || errorCode(t, rec).Code != "not_found" {
			t.Errorf("%s: %d %s", target, rec.Code, rec.Body)
		}
	}
	rec := do(h, "/api/v2/anything", tenantHeader, "tenant-a")
	if rec.Code != http.StatusNotFound || errorCode(t, rec).Code != "route_not_found" {
		t.Errorf("unknown route: %d %s", rec.Code, rec.Body)
	}
}

func TestStoreFailureMapping(t *testing.T) {
	cases := []struct {
		err    error
		status int
		code   string
	}{
		{domain.ErrUnavailable, http.StatusServiceUnavailable, "dependency_unavailable"},
		{domain.ErrTimeout, http.StatusGatewayTimeout, "query_timeout"},
		{domain.ErrOverloaded, http.StatusTooManyRequests, "too_many_requests"},
		{domain.ErrQueryTooBroad, http.StatusBadRequest, "query_too_broad"},
		{errors.New("ClickHouse list_sessions: query failed (exception code 47) SELECT secret_column"), http.StatusInternalServerError, "internal_error"},
	}
	for _, tc := range cases {
		h, logs := newRouter(t, &stubStore{fail: tc.err}, nil, time.Second)
		rec := do(h, "/api/v1/sessions", tenantHeader, "tenant-a")
		if rec.Code != tc.status || errorCode(t, rec).Code != tc.code {
			t.Errorf("%v: got %d %s", tc.err, rec.Code, rec.Body)
		}
		if strings.Contains(rec.Body.String(), "secret_column") || strings.Contains(rec.Body.String(), "exception") {
			t.Errorf("internal details leaked: %s", rec.Body)
		}
		if tc.status == http.StatusTooManyRequests && rec.Header().Get("Retry-After") == "" {
			t.Error("429 must carry Retry-After")
		}
		if tc.status >= 500 && !strings.Contains(logs.String(), "request failed") {
			t.Error("server-side failures must be logged")
		}
	}
}

func TestRequestDeadline(t *testing.T) {
	h, _ := newRouter(t, &stubStore{block: true}, nil, 20*time.Millisecond)
	started := time.Now()
	rec := do(h, "/api/v1/sessions", tenantHeader, "tenant-a")
	if rec.Code != http.StatusGatewayTimeout || errorCode(t, rec).Code != "query_timeout" {
		t.Errorf("status = %d body %s", rec.Code, rec.Body)
	}
	if time.Since(started) > time.Second {
		t.Error("request deadline was not enforced")
	}
}

func TestClientDisconnect(t *testing.T) {
	h, logs := newRouter(t, &stubStore{block: true}, nil, time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, "/api/v1/sessions", nil).WithContext(ctx)
	req.Header.Set(tenantHeader, "tenant-a")
	time.AfterFunc(20*time.Millisecond, cancel)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Body.Len() != 0 {
		t.Errorf("nothing should be written for a disconnected client: %s", rec.Body)
	}
	if !strings.Contains(logs.String(), `"status":499`) {
		t.Errorf("disconnect must be logged as 499: %s", logs)
	}
}

func TestPanicRecovery(t *testing.T) {
	h, logs := newRouter(t, &stubStore{panicMsg: "boom"}, nil, time.Second)
	rec := do(h, "/api/v1/sessions", tenantHeader, "tenant-a")
	if rec.Code != http.StatusInternalServerError || errorCode(t, rec).Code != "internal_error" {
		t.Errorf("status = %d body %s", rec.Code, rec.Body)
	}
	if !strings.Contains(logs.String(), "panic while handling request") {
		t.Error("panic must be logged")
	}
}

func TestHealthProbes(t *testing.T) {
	h, _ := newRouter(t, &stubStore{}, errors.New("clickhouse down"), time.Second)
	if rec := do(h, "/health/live"); rec.Code != http.StatusOK {
		t.Errorf("liveness must not depend on ClickHouse: %d", rec.Code)
	}
	rec := do(h, "/health/ready")
	if rec.Code != http.StatusServiceUnavailable || strings.Contains(rec.Body.String(), "clickhouse down") {
		t.Errorf("readiness: %d %s", rec.Code, rec.Body)
	}
	h, _ = newRouter(t, &stubStore{}, nil, time.Second)
	if rec := do(h, "/health/ready"); rec.Code != http.StatusOK {
		t.Errorf("readiness healthy: %d", rec.Code)
	}
}

func TestGeneratedRequestIDReplacesUnsafeValue(t *testing.T) {
	h, _ := newRouter(t, &stubStore{}, nil, time.Second)
	rec := do(h, "/health/live", "X-Request-Id", "bad id\nwith newline")
	id := rec.Header().Get("X-Request-Id")
	if id == "" || strings.ContainsAny(id, " \n") {
		t.Errorf("request id = %q", id)
	}
}

func TestPeerTrusted(t *testing.T) {
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("::1/128")}
	for addr, want := range map[string]bool{
		"10.1.2.3:5000":        true,
		"[::1]:80":             true,
		"[::ffff:10.0.0.1]:80": true,
		"11.0.0.1:5000":        false,
		"not-an-address":       false,
		"":                     false,
	} {
		if got := peerTrusted(addr, trusted); got != want {
			t.Errorf("peerTrusted(%q) = %v, want %v", addr, got, want)
		}
	}
}

func TestDevelopmentTenantIgnoresHeader(t *testing.T) {
	store := &stubStore{}
	logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
	opts := service.Options{DefaultLimit: 2, MaxLimit: 10, DefaultTimeRange: time.Hour, MaxTimeRange: 2 * time.Hour, SessionInactivity: time.Minute, Now: func() time.Time { return now }}
	api := handler.New(service.NewActorService(store, store, store, opts), service.NewSessionService(store, store, opts), service.NewDashboardService(store, opts), logger)
	h := New(Config{
		Logger: logger, RequestTimeout: time.Second, TenantHeader: tenantHeader,
		TrustedProxies:    []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")},
		DevelopmentTenant: "tenant-dev",
	}, api, readiness{})

	if rec := do(h, "/api/v1/actors"); rec.Code != http.StatusOK {
		t.Fatalf("no header in development mode: %d %s", rec.Code, rec.Body)
	}
	if rec := do(h, "/api/v1/actors", tenantHeader, "tenant-other"); rec.Code != http.StatusOK {
		t.Fatalf("header in development mode: %d", rec.Code)
	}
	for _, tenant := range store.tenants {
		if tenant != "tenant-dev" {
			t.Errorf("tenant = %q, want the configured development tenant", tenant)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/actors", nil)
	req.RemoteAddr = "203.0.113.9:4000"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Errorf("the trusted-peer check still applies in development mode: %d", rec.Code)
	}
}

// TestAllEndpoints applies the same request classes to each of the seven
// actor and session endpoints, so validation, error mapping and
// cancellation behave identically everywhere. The dashboard endpoint has
// its own tests (TestDashboardOverview*).
func TestAllEndpoints(t *testing.T) {
	long := strings.Repeat("x", 129)
	type endpoint struct {
		path       string // with a valid identifier
		badPath    string // with an identifier the contract cannot produce; "" if none
		listing    bool
		timeFilter bool
	}
	endpoints := []endpoint{
		{"/api/v1/actors", "", true, true},
		{"/api/v1/actors/u1", "/api/v1/actors/" + long, false, false},
		{"/api/v1/actors/u1/sessions", "/api/v1/actors/" + long + "/sessions", true, true},
		{"/api/v1/actors/u1/activities", "/api/v1/actors/" + long + "/activities", true, true},
		{"/api/v1/sessions", "", true, true},
		{"/api/v1/sessions/s1", "/api/v1/sessions/" + long, false, false},
		{"/api/v1/sessions/s1/activities", "/api/v1/sessions/" + long + "/activities", true, true},
	}
	expect := func(t *testing.T, rec *httptest.ResponseRecorder, status int, code string) {
		t.Helper()
		if rec.Code != status {
			t.Fatalf("status = %d, want %d: %s", rec.Code, status, rec.Body)
		}
		if code != "" {
			if got := errorCode(t, rec); got.Code != code || got.RequestID == "" {
				t.Errorf("error = %+v, want %s", got, code)
			}
		}
	}

	for _, ep := range endpoints {
		t.Run(ep.path, func(t *testing.T) {
			h, _ := newRouter(t, &stubStore{activities: sampleActivities(), found: true}, nil, time.Second)
			rec := do(h, ep.path, tenantHeader, "tenant-a")
			expect(t, rec, http.StatusOK, "")
			if !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") {
				t.Errorf("content type = %q", rec.Header().Get("Content-Type"))
			}

			// Empty results: listings return an empty page, details 404.
			h, _ = newRouter(t, &stubStore{}, nil, time.Second)
			rec = do(h, ep.path, tenantHeader, "tenant-a")
			if ep.listing {
				expect(t, rec, http.StatusOK, "")
				var page struct {
					Data       []any          `json:"data"`
					Pagination map[string]any `json:"pagination"`
				}
				_ = json.Unmarshal(rec.Body.Bytes(), &page)
				// The stub always lists one actor; every other listing is empty.
				wantRows := 0
				if ep.path == "/api/v1/actors" {
					wantRows = 1
				}
				if page.Data == nil || len(page.Data) != wantRows || page.Pagination["has_more"] != false || page.Pagination["next_cursor"] != nil {
					t.Errorf("empty page = %s", rec.Body)
				}
			} else {
				expect(t, rec, http.StatusNotFound, "not_found")
			}

			h, _ = newRouter(t, &stubStore{}, nil, time.Second)
			if ep.badPath != "" {
				expect(t, do(h, ep.badPath, tenantHeader, "tenant-a"), http.StatusBadRequest, "invalid_parameter")
			}
			if ep.listing {
				expect(t, do(h, ep.path+"?limit=11", tenantHeader, "tenant-a"), http.StatusBadRequest, "invalid_parameter")
				expect(t, do(h, ep.path+"?limit=-1", tenantHeader, "tenant-a"), http.StatusBadRequest, "invalid_parameter")
				expect(t, do(h, ep.path+"?cursor=bm90LWEtY3Vyc29y", tenantHeader, "tenant-a"), http.StatusBadRequest, "invalid_cursor")
				expect(t, do(h, ep.path+"?unknown=1", tenantHeader, "tenant-a"), http.StatusBadRequest, "invalid_parameter")
			} else {
				expect(t, do(h, ep.path+"?limit=5", tenantHeader, "tenant-a"), http.StatusBadRequest, "invalid_parameter")
			}
			if ep.timeFilter {
				expect(t, do(h, ep.path+"?from=2026-12-17T10:00:00Z&to=2026-12-17T09:00:00Z", tenantHeader, "tenant-a"), http.StatusBadRequest, "invalid_parameter")
				expect(t, do(h, ep.path+"?from=2026-12-17", tenantHeader, "tenant-a"), http.StatusBadRequest, "invalid_parameter")
			}

			h, _ = newRouter(t, &stubStore{fail: domain.ErrUnavailable}, nil, time.Second)
			expect(t, do(h, ep.path, tenantHeader, "tenant-a"), http.StatusServiceUnavailable, "dependency_unavailable")

			h, _ = newRouter(t, &stubStore{block: true}, nil, 20*time.Millisecond)
			expect(t, do(h, ep.path, tenantHeader, "tenant-a"), http.StatusGatewayTimeout, "query_timeout")

			h, logs := newRouter(t, &stubStore{block: true}, nil, time.Second)
			ctx, cancel := context.WithCancel(context.Background())
			req := httptest.NewRequest(http.MethodGet, ep.path, nil).WithContext(ctx)
			req.Header.Set(tenantHeader, "tenant-a")
			time.AfterFunc(10*time.Millisecond, cancel)
			rec = httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Body.Len() != 0 || !strings.Contains(logs.String(), `"status":499`) {
				t.Errorf("cancelled request: body %q, logs %s", rec.Body, logs)
			}
		})
	}
}

func TestDetailResponseShapes(t *testing.T) {
	h, _ := newRouter(t, &stubStore{activities: sampleActivities(), found: true}, nil, time.Second)

	rec := do(h, "/api/v1/actors/u1", tenantHeader, "tenant-a")
	var actor map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &actor); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("actor detail: %d %s", rec.Code, rec.Body)
	}
	if _, ok := actor["current_session"]; ok {
		t.Error("current_session was renamed to most_recent_session")
	}
	recent, _ := actor["most_recent_session"].(map[string]any)
	// The stub session's last event is 50 minutes old: it is the most
	// recent session but not an active one.
	if recent["session_id"] != "s1" || recent["status"] != "inactive" {
		t.Errorf("most_recent_session = %v", actor["most_recent_session"])
	}

	rec = do(h, "/api/v1/sessions/s1", tenantHeader, "tenant-a")
	var session struct {
		Session map[string]any `json:"session"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &session); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("session detail: %d %s", rec.Code, rec.Body)
	}
	if ids, ok := session.Session["actor_ids"].([]any); !ok || len(ids) != 0 {
		t.Errorf("actor_ids must be an array: %v", session.Session["actor_ids"])
	}
	if session.Session["actor_id"] != nil || session.Session["tenant_id"] != "tenant-a" {
		t.Errorf("session = %v", session.Session)
	}
	if _, leaked := session.Session["LatestEventAt"]; leaked {
		t.Error("internal fields must not be serialized")
	}
}

func TestIdentifiersAllowedByTheContractReachTheStore(t *testing.T) {
	store := &stubStore{found: true}
	h, _ := newRouter(t, store, nil, time.Second)
	// Backslash, surrounding whitespace and a slash are legal in user_id.
	for _, path := range []string{"/api/v1/actors/CORP%5Ctsmith", "/api/v1/actors/%20spaced%20", "/api/v1/actors/a%2Fb"} {
		if rec := do(h, path, tenantHeader, "tenant-a"); rec.Code != http.StatusOK {
			t.Errorf("%s: %d %s", path, rec.Code, rec.Body)
		}
	}
}

func TestDashboardOverview(t *testing.T) {
	store := &stubStore{dashboard: &domain.DashboardAggregate{
		Totals:     domain.DashboardCounts{EventCount: 4, UniqueActorCount: 2, SessionCount: 1, FailedEventCount: 1},
		Days:       []domain.DashboardDay{{Date: "2026-12-15", DashboardCounts: domain.DashboardCounts{EventCount: 4, UniqueActorCount: 2, SessionCount: 1, FailedEventCount: 1}}},
		Categories: domain.CategoryCounts{UserAction: 3, TechnicalSignal: 1},
		Outcomes:   domain.OutcomeCounts{Succeeded: 2, Failed: 1, Unspecified: 1},
	}}
	h, _ := newRouter(t, store, nil, time.Second)

	rec := do(h, "/api/v1/dashboard/overview?from=2026-12-15T00:00:00Z&to=2026-12-17T00:00:00Z", tenantHeader, "tenant-a")
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "application/json" || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("status = %d headers %v body %s", rec.Code, rec.Header(), rec.Body)
	}
	if len(store.dashboardQueries) != 1 || store.dashboardQueries[0].Tenant != "tenant-a" {
		t.Fatalf("store queries = %+v", store.dashboardQueries)
	}

	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	keys := func(v any) []string {
		m, _ := v.(map[string]any)
		out := make([]string, 0, len(m))
		for k := range m {
			out = append(out, k)
		}
		sort.Strings(out)
		return out
	}
	for field, want := range map[string]string{
		"":                   "activity_trend,category_breakdown,outcome_breakdown,summary,window",
		"window":             "from,to",
		"summary":            "failed_events,failure_rate_percent,total_events,total_sessions,unique_actors",
		"category_breakdown": "business_state,technical_signal,user_action",
		"outcome_breakdown":  "cancelled,denied,failed,succeeded,unknown,unspecified",
	} {
		v := any(body)
		if field != "" {
			v = body[field]
		}
		if got := strings.Join(keys(v), ","); got != want {
			t.Errorf("%q keys = %s, want %s", field, got, want)
		}
	}
	window, _ := body["window"].(map[string]any)
	summary, _ := body["summary"].(map[string]any)
	if window["from"] != "2026-12-15T00:00:00Z" || window["to"] != "2026-12-17T00:00:00Z" {
		t.Errorf("window = %v", window)
	}
	if summary["total_events"] != 4.0 || summary["failure_rate_percent"] != 25.0 {
		t.Errorf("summary = %v", summary)
	}
	trend, ok := body["activity_trend"].([]any)
	if !ok || len(trend) != 2 {
		t.Fatalf("activity_trend = %v", body["activity_trend"])
	}
	empty, _ := trend[1].(map[string]any)
	if empty["date"] != "2026-12-16" || empty["event_count"] != 0.0 || strings.Join(keys(empty), ",") != "date,event_count,failed_event_count,session_count,unique_actor_count" {
		t.Errorf("a day without events must be present with zero counts: %v", empty)
	}
	breakdown, _ := body["category_breakdown"].(map[string]any)
	if breakdown["business_state"] != 0.0 {
		t.Errorf("zero counts must be present: %v", breakdown)
	}

	// Without from/to the default window applies and is echoed.
	h, _ = newRouter(t, &stubStore{}, nil, time.Second)
	rec = do(h, "/api/v1/dashboard/overview", tenantHeader, "tenant-a")
	body = nil
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	window, _ = body["window"].(map[string]any)
	if rec.Code != http.StatusOK || window["from"] != "2026-12-16T12:00:00Z" || window["to"] != "2026-12-17T12:00:00Z" {
		t.Errorf("default window: %d %v", rec.Code, body["window"])
	}
}

func TestDashboardOverviewEmptyWindow(t *testing.T) {
	h, _ := newRouter(t, &stubStore{}, nil, time.Second)
	rec := do(h, "/api/v1/dashboard/overview", tenantHeader, "tenant-a")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body %s", rec.Code, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), `"summary":{"total_events":0,"unique_actors":0,"total_sessions":0,"failed_events":0,"failure_rate_percent":0}`) ||
		strings.Contains(rec.Body.String(), "null") {
		t.Errorf("empty window must be all zeros, never null: %s", rec.Body)
	}
}

func TestDashboardOverviewRejectsInvalidRequests(t *testing.T) {
	store := &stubStore{}
	h, _ := newRouter(t, store, nil, time.Second)
	const path = "/api/v1/dashboard/overview"

	rec := do(h, path)
	if rec.Code != http.StatusUnauthorized || errorCode(t, rec).Code != "missing_tenant_identity" {
		t.Errorf("missing tenant: %d %s", rec.Code, rec.Body)
	}
	for name, query := range map[string]string{
		"not a timestamp":      "?from=yesterday",
		"date only":            "?to=2026-12-17",
		"no offset":            "?from=2026-12-17T10:00:00",
		"inverted":             "?from=2026-12-17T10:00:00Z&to=2026-12-17T09:00:00Z",
		"empty window":         "?from=2026-12-17T10:00:00Z&to=2026-12-17T10:00:00Z",
		"wider than max":       "?from=2026-12-01T00:00:00Z&to=2026-12-17T00:00:00Z",
		"out of storable time": "?from=1800-01-01T00:00:00Z&to=1800-01-02T00:00:00Z",
		"unknown parameter":    "?granularity=hour",
		"tenant parameter":     "?tenant_id=tenant-b",
		"pagination parameter": "?limit=10",
		"repeated parameter":   "?from=2026-12-16T00:00:00Z&from=2026-12-16T01:00:00Z",
		"empty parameter":      "?from=",
	} {
		rec := do(h, path+query, tenantHeader, "tenant-a")
		if rec.Code != http.StatusBadRequest || errorCode(t, rec).Code != "invalid_parameter" || errorCode(t, rec).RequestID == "" {
			t.Errorf("%s: %d %s", name, rec.Code, rec.Body)
		}
	}
	if len(store.dashboardQueries) != 0 {
		t.Error("rejected requests must not query the store")
	}

	h, _ = newRouter(t, &stubStore{fail: domain.ErrQueryTooBroad}, nil, time.Second)
	if rec := do(h, path, tenantHeader, "tenant-a"); rec.Code != http.StatusBadRequest || errorCode(t, rec).Code != "query_too_broad" {
		t.Errorf("resource limit: %d %s", rec.Code, rec.Body)
	}
	h, _ = newRouter(t, &stubStore{block: true}, nil, 20*time.Millisecond)
	if rec := do(h, path, tenantHeader, "tenant-a"); rec.Code != http.StatusGatewayTimeout || errorCode(t, rec).Code != "query_timeout" {
		t.Errorf("deadline: %d %s", rec.Code, rec.Body)
	}
}
