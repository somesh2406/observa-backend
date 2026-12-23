package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

var testNow = time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)

func testOptions() Options {
	return Options{
		DefaultLimit:      2,
		MaxLimit:          5,
		DefaultTimeRange:  24 * time.Hour,
		MaxTimeRange:      7 * 24 * time.Hour,
		SessionInactivity: 30 * time.Minute,
		Now:               func() time.Time { return testNow },
	}
}

// fakeStore implements all three store interfaces over in-memory data and
// records the queries it receives.
type fakeStore struct {
	activities []domain.Activity
	sessions   []domain.SessionSummary
	actors     []domain.ActorSummary
	actorAgg   map[domain.TenantID]map[string]*domain.ActorAggregate
	sessionAgg map[domain.TenantID]map[string]*domain.SessionAggregate
	err        error

	activityQueries []domain.ActivityQuery
	sessionQueries  []domain.SessionListQuery
	actorQueries    []domain.ActorListQuery
}

// ListActivities applies the keyset semantics of the real store so that
// pagination can be verified end to end.
func (f *fakeStore) ListActivities(_ context.Context, q domain.ActivityQuery) ([]domain.Activity, error) {
	f.activityQueries = append(f.activityQueries, q)
	if f.err != nil {
		return nil, f.err
	}
	var out []domain.Activity
	items := f.activities
	if q.Order == domain.Descending {
		items = reversed(items)
	}
	for _, a := range items {
		if q.After != nil && !after(a.Position, *q.After, q.Order) {
			continue
		}
		out = append(out, a)
		if len(out) == q.Limit {
			break
		}
	}
	return out, nil
}

func after(p, cursor domain.Position, order domain.SortOrder) bool {
	cmp := p.Time.Compare(cursor.Time)
	if cmp == 0 {
		cmp = strings.Compare(p.Key, cursor.Key)
	}
	if order == domain.Descending {
		return cmp < 0
	}
	return cmp > 0
}

func reversed[T any](in []T) []T {
	out := make([]T, len(in))
	for i, v := range in {
		out[len(in)-1-i] = v
	}
	return out
}

func (f *fakeStore) ListSessions(_ context.Context, q domain.SessionListQuery) ([]domain.SessionSummary, error) {
	f.sessionQueries = append(f.sessionQueries, q)
	if f.err != nil {
		return nil, f.err
	}
	var out []domain.SessionSummary
	for _, s := range f.sessions {
		if q.After != nil && !after(domain.Position{Time: s.LastActivityAt, Key: s.SessionID}, *q.After, q.Order) {
			continue
		}
		out = append(out, s)
		if len(out) == q.Limit {
			break
		}
	}
	return out, nil
}

func (f *fakeStore) GetSession(_ context.Context, tenant domain.TenantID, id string) (*domain.SessionAggregate, error) {
	if f.err != nil {
		return nil, f.err
	}
	if agg, ok := f.sessionAgg[tenant][id]; ok {
		return agg, nil
	}
	return nil, domain.ErrNotFound
}

func (f *fakeStore) ListActors(_ context.Context, q domain.ActorListQuery) ([]domain.ActorSummary, error) {
	f.actorQueries = append(f.actorQueries, q)
	if f.err != nil {
		return nil, f.err
	}
	var out []domain.ActorSummary
	for _, a := range f.actors {
		if q.After != nil && !after(domain.Position{Time: a.LastActivityAt, Key: a.ActorID}, *q.After, q.Order) {
			continue
		}
		out = append(out, a)
		if len(out) == q.Limit {
			break
		}
	}
	return out, nil
}

func (f *fakeStore) GetActor(_ context.Context, tenant domain.TenantID, id string) (*domain.ActorAggregate, error) {
	if f.err != nil {
		return nil, f.err
	}
	if agg, ok := f.actorAgg[tenant][id]; ok {
		return agg, nil
	}
	return nil, domain.ErrNotFound
}

func tenantCtx(tenant domain.TenantID) context.Context {
	return domain.WithTenant(context.Background(), tenant)
}

func activitiesAt(times ...time.Time) []domain.Activity {
	var out []domain.Activity
	for i, t := range times {
		key := fmt.Sprintf("%064d", i)
		out = append(out, domain.Activity{EventID: fmt.Sprintf("e%d", i), OccurredAt: t, Position: domain.Position{Time: t, Key: key}})
	}
	return out
}

func TestActivityPaginationHasNoDuplicatesOrGaps(t *testing.T) {
	base := testNow.Add(-time.Hour)
	// Three events share one timestamp: the dedup_key tie-breaker must
	// still give a total order across page boundaries.
	store := &fakeStore{activities: activitiesAt(base, base.Add(time.Second), base.Add(time.Second), base.Add(time.Second), base.Add(2*time.Second))}
	svc := NewSessionService(store, store, testOptions())

	for _, order := range []string{"asc", "desc"} {
		var seen []string
		cursor := ""
		for pages := 0; ; pages++ {
			if pages > 10 {
				t.Fatal("pagination did not terminate")
			}
			page, err := svc.ListSessionActivities(tenantCtx("t"), "s1", ActivityParams{PageParams: PageParams{Limit: 2, Cursor: cursor, Order: order}})
			if err != nil {
				t.Fatal(err)
			}
			for _, a := range page.Data {
				seen = append(seen, a.EventID)
			}
			if page.Pagination.Limit != 2 || len(page.Data) > 2 {
				t.Fatalf("page size %d / limit %d", len(page.Data), page.Pagination.Limit)
			}
			if !page.Pagination.HasMore {
				if page.Pagination.NextCursor != nil {
					t.Fatal("last page must not carry a cursor")
				}
				break
			}
			cursor = *page.Pagination.NextCursor
		}
		want := "e0,e1,e2,e3,e4"
		if order == "desc" {
			want = "e4,e3,e2,e1,e0"
		}
		if got := strings.Join(seen, ","); got != want {
			t.Errorf("%s: got %s, want %s", order, got, want)
		}
	}
}

func TestActivityFiltersAndDefaults(t *testing.T) {
	store := &fakeStore{}
	opts := testOptions()
	actors := NewActorService(store, store, store, opts)
	sessions := NewSessionService(store, store, opts)
	from := testNow.Add(-time.Hour)

	if _, err := actors.ListActorActivities(tenantCtx("tenant-a"), "u1", ActivityParams{
		TimeParams: TimeParams{From: &from}, SessionID: "s1", ApplicationID: "app", Category: "business_state", Outcome: "failed", EventName: "loan.submit",
	}); err != nil {
		t.Fatal(err)
	}
	q := store.activityQueries[0]
	if q.Tenant != "tenant-a" || q.Filter.ActorID != "u1" || q.Filter.SessionID != "s1" || q.Filter.ApplicationID != "app" ||
		q.Filter.Category != domain.CategoryBusinessState || q.Filter.Outcome != domain.OutcomeFailed || q.Filter.EventName != "loan.submit" ||
		!q.Filter.From.Equal(from) || q.Filter.To != nil {
		t.Errorf("filters not propagated: %+v", q)
	}
	if q.Order != domain.Descending || q.Limit != opts.DefaultLimit+1 {
		t.Errorf("actor activities default: order %s limit %d", q.Order, q.Limit)
	}

	if _, err := sessions.ListSessionActivities(tenantCtx("tenant-a"), "s1", ActivityParams{}); err != nil {
		t.Fatal(err)
	}
	if q := store.activityQueries[1]; q.Order != domain.Ascending || q.Filter.SessionID != "s1" {
		t.Errorf("session activities must default to chronological order: %+v", q)
	}
}

func TestValidationErrors(t *testing.T) {
	store := &fakeStore{}
	opts := testOptions()
	actors := NewActorService(store, store, store, opts)
	sessions := NewSessionService(store, store, opts)
	ctx := tenantCtx("t")
	later := testNow
	earlier := testNow.Add(-time.Hour)
	ancient := time.Date(1800, 1, 1, 0, 0, 0, 0, time.UTC)

	cases := map[string]error{}
	_, cases["limit too large"] = sessions.ListSessionActivities(ctx, "s", ActivityParams{PageParams: PageParams{Limit: 6}})
	_, cases["negative limit"] = sessions.ListSessionActivities(ctx, "s", ActivityParams{PageParams: PageParams{Limit: -1}})
	_, cases["bad order"] = sessions.ListSessionActivities(ctx, "s", ActivityParams{PageParams: PageParams{Order: "up"}})
	_, cases["bad category"] = sessions.ListSessionActivities(ctx, "s", ActivityParams{Category: "navigation"})
	_, cases["bad outcome"] = sessions.ListSessionActivities(ctx, "s", ActivityParams{Outcome: "error"})
	_, cases["bad event name"] = sessions.ListSessionActivities(ctx, "s", ActivityParams{EventName: "Not Valid"})
	_, cases["session in query"] = sessions.ListSessionActivities(ctx, "s", ActivityParams{SessionID: "other"})
	_, cases["inverted window"] = sessions.ListSessionActivities(ctx, "s", ActivityParams{TimeParams: TimeParams{From: &later, To: &earlier}})
	_, cases["out of range"] = sessions.ListSessionActivities(ctx, "s", ActivityParams{TimeParams: TimeParams{From: &ancient}})
	_, cases["bad session id"] = sessions.ListSessionActivities(ctx, strings.Repeat("s", 129), ActivityParams{})
	_, cases["empty session id"] = sessions.GetSession(ctx, "")
	_, cases["bad actor id"] = actors.GetActor(ctx, strings.Repeat("x", 200))
	_, cases["bad sort"] = sessions.ListSessions(ctx, SessionListParams{Sort: "duration"})
	_, cases["bad status"] = sessions.ListSessions(ctx, SessionListParams{Status: "completed"})
	_, cases["window too wide"] = sessions.ListSessions(ctx, SessionListParams{TimeParams: TimeParams{From: ptr(testNow.Add(-8 * 24 * time.Hour))}})
	_, cases["actors window too wide"] = actors.ListActors(ctx, ActorListParams{TimeParams: TimeParams{From: ptr(testNow.Add(-30 * 24 * time.Hour)), To: ptr(testNow)}})
	_, cases["actor in query and path"] = sessions.ListActorSessions(ctx, "u1", SessionListParams{ActorID: "u2"})

	for name, err := range cases {
		if !errors.Is(err, domain.ErrInvalidArgument) {
			t.Errorf("%s: err = %v, want invalid argument", name, err)
		}
	}
	if len(store.activityQueries)+len(store.sessionQueries)+len(store.actorQueries) != 0 {
		t.Error("invalid requests must not reach the store")
	}
}

func ptr[T any](v T) *T { return &v }

func TestTenantScopeIsRequiredAndPropagated(t *testing.T) {
	store := &fakeStore{}
	opts := testOptions()
	actors := NewActorService(store, store, store, opts)
	sessions := NewSessionService(store, store, opts)

	for name, call := range map[string]func(context.Context) error{
		"list actors":   func(c context.Context) error { _, err := actors.ListActors(c, ActorListParams{}); return err },
		"get actor":     func(c context.Context) error { _, err := actors.GetActor(c, "u"); return err },
		"list sessions": func(c context.Context) error { _, err := sessions.ListSessions(c, SessionListParams{}); return err },
		"get session":   func(c context.Context) error { _, err := sessions.GetSession(c, "s"); return err },
		"activities": func(c context.Context) error {
			_, err := sessions.ListSessionActivities(c, "s", ActivityParams{})
			return err
		},
	} {
		if err := call(context.Background()); !errors.Is(err, domain.ErrMissingTenant) {
			t.Errorf("%s without tenant: err = %v", name, err)
		}
	}

	_, _ = actors.ListActors(tenantCtx("tenant-b"), ActorListParams{})
	_, _ = sessions.ListSessions(tenantCtx("tenant-b"), SessionListParams{})
	if store.actorQueries[0].Tenant != "tenant-b" || store.sessionQueries[0].Tenant != "tenant-b" {
		t.Error("tenant must be passed to every store query")
	}
}

func TestCursorIsBoundToTenantAndFilters(t *testing.T) {
	base := testNow.Add(-time.Hour)
	store := &fakeStore{activities: activitiesAt(base, base.Add(time.Second), base.Add(2*time.Second))}
	sessions := NewSessionService(store, store, testOptions())

	page, err := sessions.ListSessionActivities(tenantCtx("tenant-a"), "s1", ActivityParams{PageParams: PageParams{Limit: 1}})
	if err != nil || page.Pagination.NextCursor == nil {
		t.Fatalf("first page: %v", err)
	}
	cursor := *page.Pagination.NextCursor

	for name, call := range map[string]func() error{
		"other tenant": func() error {
			_, err := sessions.ListSessionActivities(tenantCtx("tenant-b"), "s1", ActivityParams{PageParams: PageParams{Limit: 1, Cursor: cursor}})
			return err
		},
		"other session": func() error {
			_, err := sessions.ListSessionActivities(tenantCtx("tenant-a"), "s2", ActivityParams{PageParams: PageParams{Limit: 1, Cursor: cursor}})
			return err
		},
		"changed filter": func() error {
			_, err := sessions.ListSessionActivities(tenantCtx("tenant-a"), "s1", ActivityParams{PageParams: PageParams{Limit: 1, Cursor: cursor}, Outcome: "failed"})
			return err
		},
		"changed order": func() error {
			_, err := sessions.ListSessionActivities(tenantCtx("tenant-a"), "s1", ActivityParams{PageParams: PageParams{Limit: 1, Cursor: cursor, Order: "desc"}})
			return err
		},
		"other endpoint": func() error {
			_, err := sessions.ListSessions(tenantCtx("tenant-a"), SessionListParams{PageParams: PageParams{Cursor: cursor}})
			return err
		},
	} {
		if err := call(); !errors.Is(err, domain.ErrInvalidCursor) {
			t.Errorf("%s: err = %v, want ErrInvalidCursor", name, err)
		}
	}

	// A different page size is allowed with the same cursor.
	if _, err := sessions.ListSessionActivities(tenantCtx("tenant-a"), "s1", ActivityParams{PageParams: PageParams{Limit: 3, Cursor: cursor}}); err != nil {
		t.Errorf("limit change: %v", err)
	}
}

func TestListingWindowIsDefaultedAndFrozen(t *testing.T) {
	clock := testNow
	opts := testOptions()
	opts.Now = func() time.Time { return clock }
	store := &fakeStore{actors: []domain.ActorSummary{
		{ActorID: "u3", LastActivityAt: testNow.Add(-time.Minute)},
		{ActorID: "u2", LastActivityAt: testNow.Add(-2 * time.Minute)},
		{ActorID: "u1", LastActivityAt: testNow.Add(-3 * time.Minute)},
	}}
	actors := NewActorService(store, store, store, opts)

	first, err := actors.ListActors(tenantCtx("t"), ActorListParams{PageParams: PageParams{Limit: 2}})
	if err != nil {
		t.Fatal(err)
	}
	want := domain.TimeWindow{From: testNow.Add(-24 * time.Hour), To: testNow}
	if *first.Window != want || store.actorQueries[0].Window != want {
		t.Fatalf("default window = %+v", first.Window)
	}
	if store.actorQueries[0].Order != domain.Descending {
		t.Error("actors default to most recently active first")
	}

	clock = testNow.Add(time.Hour) // time passes between pages
	second, err := actors.ListActors(tenantCtx("t"), ActorListParams{PageParams: PageParams{Limit: 2, Cursor: *first.Pagination.NextCursor}})
	if err != nil {
		t.Fatal(err)
	}
	if store.actorQueries[1].Window != want || *second.Window != want {
		t.Errorf("second page must reuse the frozen window, got %+v", store.actorQueries[1].Window)
	}
	if len(second.Data) != 1 || second.Data[0].ActorID != "u1" || second.Pagination.HasMore {
		t.Errorf("second page = %+v", second)
	}
}

func TestSessionListingScopesAndStatus(t *testing.T) {
	store := &fakeStore{sessions: []domain.SessionSummary{
		{SessionID: "s-active", StartedAt: testNow.Add(-40 * time.Minute), LastActivityAt: testNow.Add(-10 * time.Minute)},
		{SessionID: "s-idle", StartedAt: testNow.Add(-3 * time.Hour), LastActivityAt: testNow.Add(-2 * time.Hour)},
	}}
	sessions := NewSessionService(store, store, testOptions())

	page, err := sessions.ListSessions(tenantCtx("t"), SessionListParams{Status: "active", Sort: "started_at"})
	if err != nil {
		t.Fatal(err)
	}
	q := store.sessionQueries[0]
	if q.Window == nil || q.Status != domain.SessionActive || q.Sort != domain.SessionSortStartedAt || !q.ActiveSince.Equal(testNow.Add(-30*time.Minute)) {
		t.Errorf("unscoped listing query = %+v", q)
	}
	if page.Data[0].Status != domain.SessionActive || page.Data[1].Status != domain.SessionInactive || page.Data[0].DurationMS != 30*60*1000 {
		t.Errorf("derived values = %+v", page.Data)
	}

	if _, err := sessions.ListActorSessions(tenantCtx("t"), "u1", SessionListParams{}); err != nil {
		t.Fatal(err)
	}
	if q := store.sessionQueries[1]; q.Window != nil || q.ActorID != "u1" {
		t.Errorf("actor-scoped listing must not impose a default window: %+v", q)
	}
	from := testNow.Add(-90 * 24 * time.Hour)
	if _, err := sessions.ListActorSessions(tenantCtx("t"), "u1", SessionListParams{TimeParams: TimeParams{From: &from}}); err != nil {
		t.Fatalf("actor-scoped listing may use a long window: %v", err)
	}
	if q := store.sessionQueries[2]; q.Window == nil || !q.Window.From.Equal(from) || !q.Window.To.Equal(testNow) {
		t.Errorf("actor window = %+v", q.Window)
	}
}

func TestGetActorAssemblesDetail(t *testing.T) {
	last := testNow.Add(-5 * time.Minute)
	store := &fakeStore{
		activities: activitiesAt(last.Add(-time.Minute), last),
		actorAgg: map[domain.TenantID]map[string]*domain.ActorAggregate{"t": {"u1": {
			FirstActivityAt: last.Add(-time.Hour), LastActivityAt: last, SessionCount: 2, LatestSessionID: "s2",
			Breakdown: domain.ActivityBreakdown{ActivityCount: 9, FailureCount: 1}, SourceApplications: []string{"urn:a"},
		}}},
		sessionAgg: map[domain.TenantID]map[string]*domain.SessionAggregate{"t": {"s2": {
			Summary: domain.SessionSummary{SessionID: "s2", StartedAt: last.Add(-time.Minute), LastActivityAt: last},
		}}},
	}
	actors := NewActorService(store, store, store, testOptions())

	detail, err := actors.GetActor(tenantCtx("t"), "u1")
	if err != nil {
		t.Fatal(err)
	}
	if detail.Actor.TenantID != "t" || detail.SessionSummary.SessionCount != 2 || detail.ActivitySummary.FailureCount != 1 {
		t.Errorf("summary = %+v", detail)
	}
	if detail.MostRecentActivity == nil || detail.MostRecentActivity.EventID != "e1" {
		t.Errorf("most recent activity = %+v", detail.MostRecentActivity)
	}
	if q := store.activityQueries[0]; q.Limit != 1 || q.Order != domain.Descending || q.Filter.ActorID != "u1" {
		t.Errorf("most recent activity must be a bounded query: %+v", q)
	}
	if detail.MostRecentSession == nil || detail.MostRecentSession.Status != domain.SessionActive || detail.MostRecentSession.DurationMS != 60000 {
		t.Errorf("most recent session = %+v", detail.MostRecentSession)
	}

	if _, err := actors.GetActor(tenantCtx("other-tenant"), "u1"); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("actor of another tenant: err = %v, want ErrNotFound", err)
	}
}

func TestGetSessionDetail(t *testing.T) {
	start := testNow.Add(-2 * time.Hour)
	store := &fakeStore{sessionAgg: map[domain.TenantID]map[string]*domain.SessionAggregate{"t": {"s1": {
		Summary:   domain.SessionSummary{SessionID: "s1", StartedAt: start, LastActivityAt: start.Add(90 * time.Second), SourceApplications: []string{"urn:a"}, ApplicationIDs: []string{}},
		Breakdown: domain.ActivityBreakdown{ActivityCount: 4},
		SourceIDs: []string{"src"},
	}}}}
	sessions := NewSessionService(store, store, testOptions())

	detail, err := sessions.GetSession(tenantCtx("t"), "s1")
	if err != nil {
		t.Fatal(err)
	}
	if detail.Session.TenantID != "t" || detail.Session.Status != domain.SessionInactive || detail.TimeBoundaries.DurationMS != 90000 || detail.ActivitySummary.ActivityCount != 4 {
		t.Errorf("detail = %+v", detail)
	}
	if _, err := sessions.GetSession(tenantCtx("t"), "missing"); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("missing session: err = %v", err)
	}
}

func TestStoreErrorsPropagate(t *testing.T) {
	store := &fakeStore{err: domain.ErrUnavailable}
	sessions := NewSessionService(store, store, testOptions())
	if _, err := sessions.ListSessions(tenantCtx("t"), SessionListParams{}); !errors.Is(err, domain.ErrUnavailable) {
		t.Errorf("err = %v", err)
	}
}

func TestEmptyPageIsNotNull(t *testing.T) {
	sessions := NewSessionService(&fakeStore{}, &fakeStore{}, testOptions())
	page, err := sessions.ListSessionActivities(tenantCtx("t"), "s1", ActivityParams{})
	if err != nil {
		t.Fatal(err)
	}
	if page.Data == nil || len(page.Data) != 0 || page.Pagination.HasMore || page.Pagination.NextCursor != nil {
		t.Errorf("empty page = %+v", page)
	}
}

// Cursors are not signed, so values decoded from them are held to the same
// policy as request parameters.
func TestForgedCursorCannotWidenTheWindow(t *testing.T) {
	store := &fakeStore{}
	opts := testOptions()
	actors := NewActorService(store, store, store, opts)
	sessions := NewSessionService(store, store, opts)
	ctx := tenantCtx("t")
	position := domain.Position{Time: testNow, Key: "k"}
	wide := domain.TimeWindow{From: testNow.Add(-365 * 24 * time.Hour), To: testNow}

	actorFP := domain.Fingerprint("t", domain.OpListActors, "", "", "desc", "", "")
	forged := domain.NewCursor(domain.OpListActors, actorFP, position).WithWindow(wide).Encode()
	if _, err := actors.ListActors(ctx, ActorListParams{PageParams: PageParams{Cursor: forged}}); !errors.Is(err, domain.ErrInvalidCursor) {
		t.Errorf("actor cursor wider than max_time_range: err = %v", err)
	}
	ok := domain.NewCursor(domain.OpListActors, actorFP, position).WithWindow(domain.TimeWindow{From: testNow.Add(-time.Hour), To: testNow}).Encode()
	if _, err := actors.ListActors(ctx, ActorListParams{PageParams: PageParams{Cursor: ok}}); err != nil {
		t.Errorf("valid cursor rejected: %v", err)
	}

	sessionFP := domain.Fingerprint("t", domain.OpListSessions, "", "", "", "", "last_activity_at", "desc", "", "")
	for name, cursor := range map[string]string{
		"wide window":    domain.NewCursor(domain.OpListSessions, sessionFP, position).WithWindow(wide).WithAsOf(testNow).Encode(),
		"future as_of":   domain.NewCursor(domain.OpListSessions, sessionFP, position).WithWindow(domain.TimeWindow{From: testNow.Add(-time.Hour), To: testNow}).WithAsOf(testNow.Add(time.Hour)).Encode(),
		"missing as_of":  domain.NewCursor(domain.OpListSessions, sessionFP, position).WithWindow(domain.TimeWindow{From: testNow.Add(-time.Hour), To: testNow}).Encode(),
		"missing window": domain.NewCursor(domain.OpListSessions, sessionFP, position).WithAsOf(testNow).Encode(),
	} {
		if _, err := sessions.ListSessions(ctx, SessionListParams{PageParams: PageParams{Cursor: cursor}}); !errors.Is(err, domain.ErrInvalidCursor) {
			t.Errorf("%s: err = %v, want ErrInvalidCursor", name, err)
		}
	}
	if len(store.actorQueries) != 1 || len(store.sessionQueries) != 0 {
		t.Errorf("rejected cursors must not reach the store: %d %d", len(store.actorQueries), len(store.sessionQueries))
	}
	// Control: the same fingerprint with a policy-conforming window works,
	// so the rejections above are due to the policy.
	valid := domain.NewCursor(domain.OpListSessions, sessionFP, position).WithWindow(domain.TimeWindow{From: testNow.Add(-time.Hour), To: testNow}).WithAsOf(testNow).Encode()
	if _, err := sessions.ListSessions(ctx, SessionListParams{PageParams: PageParams{Cursor: valid}}); err != nil {
		t.Errorf("valid session cursor rejected: %v", err)
	}

	// Actor-scoped session listings have no max_time_range, so a long
	// frozen window is legitimate there.
	actorSessionFP := domain.Fingerprint("t", domain.OpListSessions, "u1", "", "", "", "last_activity_at", "desc", "", "")
	long := domain.NewCursor(domain.OpListSessions, actorSessionFP, position).WithWindow(wide).WithAsOf(testNow).Encode()
	if _, err := sessions.ListActorSessions(ctx, "u1", SessionListParams{PageParams: PageParams{Cursor: long}}); err != nil {
		t.Errorf("actor-scoped cursor with a long window: %v", err)
	}
}

func TestStatusUsesTheSessionsLatestEvent(t *testing.T) {
	// The listing window ended long ago, but the session has a newer event.
	store := &fakeStore{sessions: []domain.SessionSummary{{
		SessionID: "s1", StartedAt: testNow.Add(-5 * time.Hour), LastActivityAt: testNow.Add(-4 * time.Hour),
		LatestEventAt: testNow.Add(-time.Minute),
	}}}
	to := testNow.Add(-3 * time.Hour)
	page, err := NewSessionService(store, store, testOptions()).ListSessions(tenantCtx("t"), SessionListParams{TimeParams: TimeParams{To: &to}})
	if err != nil {
		t.Fatal(err)
	}
	if page.Data[0].Status != domain.SessionActive || page.Data[0].DurationMS != int64(time.Hour/time.Millisecond) {
		t.Errorf("summary = %+v", page.Data[0])
	}
}
