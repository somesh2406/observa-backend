package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

type fakeDashboardStore struct {
	agg     *domain.DashboardAggregate
	err     error
	queries []domain.DashboardQuery
}

func (f *fakeDashboardStore) Overview(_ context.Context, q domain.DashboardQuery) (*domain.DashboardAggregate, error) {
	f.queries = append(f.queries, q)
	if f.err != nil {
		return nil, f.err
	}
	if f.agg != nil {
		return f.agg, nil
	}
	return &domain.DashboardAggregate{Days: []domain.DashboardDay{}}, nil
}

func TestDashboardDefaultWindow(t *testing.T) {
	store := &fakeDashboardStore{}
	got, err := NewDashboardService(store, testOptions()).Overview(tenantCtx("t"), DashboardParams{})
	if err != nil {
		t.Fatal(err)
	}
	want := domain.TimeWindow{From: testNow.Add(-24 * time.Hour), To: testNow}
	if got.Window != want || store.queries[0].Window != want {
		t.Errorf("default window = %+v, store window = %+v", got.Window, store.queries[0].Window)
	}
	// testNow is 12:00 UTC, so a 24h window overlaps two calendar days.
	if len(got.ActivityTrend) != 2 || got.ActivityTrend[0].Date != "2026-12-16" || got.ActivityTrend[1].Date != "2026-12-17" {
		t.Errorf("trend = %+v", got.ActivityTrend)
	}
}

func TestDashboardExplicitWindow(t *testing.T) {
	store := &fakeDashboardStore{}
	from := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	got, err := NewDashboardService(store, testOptions()).Overview(tenantCtx("t"), DashboardParams{TimeParams{From: &from, To: &to}})
	if err != nil {
		t.Fatal(err)
	}
	want := domain.TimeWindow{From: from, To: to}
	if got.Window != want || store.queries[0].Window != want {
		t.Errorf("window = %+v", got.Window)
	}
	// [from, to) ends at midnight, so 12-13 is not part of the trend.
	if len(got.ActivityTrend) != 3 || got.ActivityTrend[2].Date != "2026-12-12" {
		t.Errorf("trend = %+v", got.ActivityTrend)
	}

	// Only from: to defaults to now. Only to: from defaults to
	// default_time_range before it.
	if _, err := NewDashboardService(store, testOptions()).Overview(tenantCtx("t"), DashboardParams{TimeParams{From: ptr(testNow.Add(-3 * time.Hour))}}); err != nil {
		t.Fatal(err)
	}
	if w := store.queries[1].Window; w.From != testNow.Add(-3*time.Hour) || w.To != testNow {
		t.Errorf("from only: %+v", w)
	}
	if _, err := NewDashboardService(store, testOptions()).Overview(tenantCtx("t"), DashboardParams{TimeParams{To: &to}}); err != nil {
		t.Fatal(err)
	}
	if w := store.queries[2].Window; w.From != to.Add(-24*time.Hour) || w.To != to {
		t.Errorf("to only: %+v", w)
	}
}

func TestDashboardInvalidWindows(t *testing.T) {
	store := &fakeDashboardStore{}
	svc := NewDashboardService(store, testOptions())
	ctx := tenantCtx("t")
	ancient := time.Date(1800, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := map[string]TimeParams{
		"inverted":          {From: ptr(testNow), To: ptr(testNow.Add(-time.Hour))},
		"empty":             {From: ptr(testNow), To: ptr(testNow)},
		"wider than max":    {From: ptr(testNow.Add(-8 * 24 * time.Hour)), To: ptr(testNow)},
		"default from > to": {From: ptr(testNow.Add(time.Hour))},
		"out of range":      {From: &ancient},
	}
	for name, params := range cases {
		if _, err := svc.Overview(ctx, DashboardParams{params}); !errors.Is(err, domain.ErrInvalidArgument) {
			t.Errorf("%s: err = %v, want invalid argument", name, err)
		}
	}
	if len(store.queries) != 0 {
		t.Error("invalid requests must not reach the store")
	}
}

func TestDashboardEmptyWindowIsAllZero(t *testing.T) {
	got, err := NewDashboardService(&fakeDashboardStore{}, testOptions()).Overview(tenantCtx("t"), DashboardParams{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Summary != (domain.DashboardSummary{}) || got.CategoryBreakdown != (domain.CategoryCounts{}) || got.OutcomeBreakdown != (domain.OutcomeCounts{}) {
		t.Errorf("empty window = %+v", got)
	}
	for _, day := range got.ActivityTrend {
		if day.EventCount+day.UniqueActorCount+day.SessionCount+day.FailedEventCount != 0 {
			t.Errorf("day %s must be zero: %+v", day.Date, day)
		}
	}
}

func TestDashboardSummaryAndTrend(t *testing.T) {
	store := &fakeDashboardStore{agg: &domain.DashboardAggregate{
		Totals: domain.DashboardCounts{EventCount: 24850, UniqueActorCount: 3240, SessionCount: 5680, FailedEventCount: 142},
		Days: []domain.DashboardDay{
			{Date: "2026-12-10", DashboardCounts: domain.DashboardCounts{EventCount: 3, UniqueActorCount: 2, SessionCount: 1, FailedEventCount: 1}},
			{Date: "2026-12-12", DashboardCounts: domain.DashboardCounts{EventCount: 4}},
		},
		Categories: domain.CategoryCounts{UserAction: 1},
		Outcomes:   domain.OutcomeCounts{Failed: 142},
	}}
	from := time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC)
	to := time.Date(2026, 12, 12, 6, 0, 0, 0, time.UTC)
	got, err := NewDashboardService(store, testOptions()).Overview(tenantCtx("t"), DashboardParams{TimeParams{From: &from, To: &to}})
	if err != nil {
		t.Fatal(err)
	}
	want := domain.DashboardSummary{TotalEvents: 24850, UniqueActors: 3240, TotalSessions: 5680, FailedEvents: 142, FailureRatePercent: 0.57}
	if got.Summary != want {
		t.Errorf("summary = %+v, want %+v", got.Summary, want)
	}
	wantTrend := []domain.DailyActivity{
		{Date: "2026-12-10", EventCount: 3, UniqueActorCount: 2, SessionCount: 1, FailedEventCount: 1},
		{Date: "2026-12-11"}, // no events: zero, not missing
		{Date: "2026-12-12", EventCount: 4},
	}
	if len(got.ActivityTrend) != len(wantTrend) {
		t.Fatalf("trend = %+v", got.ActivityTrend)
	}
	for i := range wantTrend {
		if got.ActivityTrend[i] != wantTrend[i] {
			t.Errorf("trend[%d] = %+v, want %+v", i, got.ActivityTrend[i], wantTrend[i])
		}
	}
	if got.CategoryBreakdown.UserAction != 1 || got.OutcomeBreakdown.Failed != 142 {
		t.Errorf("breakdowns not passed through: %+v %+v", got.CategoryBreakdown, got.OutcomeBreakdown)
	}
}

func TestFailureRatePercent(t *testing.T) {
	for _, tc := range []struct {
		failed, total uint64
		want          float64
	}{
		{0, 0, 0},
		{0, 10, 0},
		{1, 3, 33.33},
		{2, 3, 66.67},
		{142, 24850, 0.57},
		{1, 1, 100},
		{1, 1_000_000, 0}, // below 0.005% rounds to 0
	} {
		if got := failureRatePercent(tc.failed, tc.total); got != tc.want {
			t.Errorf("failureRatePercent(%d, %d) = %v, want %v", tc.failed, tc.total, got, tc.want)
		}
	}
}

func TestDashboardTenantAndStoreErrors(t *testing.T) {
	store := &fakeDashboardStore{}
	svc := NewDashboardService(store, testOptions())
	if _, err := svc.Overview(context.Background(), DashboardParams{}); !errors.Is(err, domain.ErrMissingTenant) {
		t.Errorf("without tenant: err = %v", err)
	}
	if len(store.queries) != 0 {
		t.Error("a request without tenant must not reach the store")
	}
	if _, err := svc.Overview(tenantCtx("tenant-b"), DashboardParams{}); err != nil || store.queries[0].Tenant != "tenant-b" {
		t.Errorf("tenant must be passed to the store: %+v, %v", store.queries, err)
	}

	store.err = domain.ErrUnavailable
	if _, err := svc.Overview(tenantCtx("t"), DashboardParams{}); !errors.Is(err, domain.ErrUnavailable) {
		t.Errorf("store error must propagate: %v", err)
	}

	// A day the store reports outside the window is a bucketing bug, not data.
	store.err = nil
	store.agg = &domain.DashboardAggregate{Days: []domain.DashboardDay{{Date: "1999-01-01"}}}
	if _, err := svc.Overview(tenantCtx("t"), DashboardParams{}); err == nil {
		t.Error("a day outside the window must be an error")
	}
}
