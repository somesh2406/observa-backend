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
	fail       error
	block      bool // wait for the request context to end
	panicMsg   string
	tenants    []domain.TenantID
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
	return nil, domain.ErrNotFound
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
		"control char in id":             {"/api/v1/actors/a%00b", "invalid_parameter"},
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
		{domain.ErrTimeout, http.StatusRequestTimeout, "query_timeout"},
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
	if rec.Code != http.StatusRequestTimeout || errorCode(t, rec).Code != "query_timeout" {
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
