package service

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

// DashboardStore aggregates a tenant's events over a window.
type DashboardStore interface {
	Overview(ctx context.Context, q domain.DashboardQuery) (*domain.DashboardAggregate, error)
}

// DashboardService answers "what happened across the tenant in this period".
type DashboardService struct {
	store DashboardStore
	opts  Options
}

func NewDashboardService(store DashboardStore, opts Options) *DashboardService {
	return &DashboardService{store: store, opts: opts}
}

// DashboardParams are the caller-supplied dashboard parameters.
type DashboardParams struct {
	TimeParams
}

// Overview returns the tenant's aggregate activity inside the reporting
// window. The window follows the tenant-wide listing policy: to defaults
// to now, from to default_time_range before to, and the span may not
// exceed max_time_range.
//
// The activity trend has one entry per UTC calendar day that overlaps the
// window, oldest first; days without events are reported with zero counts.
// The first and last days cover only the part inside the window.
func (s *DashboardService) Overview(ctx context.Context, params DashboardParams) (*domain.DashboardOverview, error) {
	tenant, err := domain.TenantFrom(ctx)
	if err != nil {
		return nil, err
	}
	window, err := s.opts.boundedWindow(params.TimeParams, s.opts.now())
	if err != nil {
		return nil, err
	}

	agg, err := s.store.Overview(ctx, domain.DashboardQuery{Tenant: tenant, Window: window})
	if err != nil {
		return nil, err
	}
	trend, err := dailyTrend(window, agg.Days)
	if err != nil {
		return nil, err
	}

	return &domain.DashboardOverview{
		Window: window,
		Summary: domain.DashboardSummary{
			TotalEvents:        agg.Totals.EventCount,
			UniqueActors:       agg.Totals.UniqueActorCount,
			TotalSessions:      agg.Totals.SessionCount,
			FailedEvents:       agg.Totals.FailedEventCount,
			FailureRatePercent: failureRatePercent(agg.Totals.FailedEventCount, agg.Totals.EventCount),
		},
		ActivityTrend:     trend,
		CategoryBreakdown: agg.Categories,
		OutcomeBreakdown:  agg.Outcomes,
	}, nil
}

// failureRatePercent is failed / total * 100, rounded to two decimals, and
// 0 when total is 0.
func failureRatePercent(failed, total uint64) float64 {
	if total == 0 {
		return 0
	}
	return math.Round(float64(failed)/float64(total)*100*100) / 100
}

// dailyTrend returns one entry per UTC day overlapping window, in
// ascending order, filled from days (the days that have events). The
// number of entries is bounded by max_time_range.
func dailyTrend(window domain.TimeWindow, days []domain.DashboardDay) ([]domain.DailyActivity, error) {
	byDate := make(map[string]domain.DashboardCounts, len(days))
	for _, d := range days {
		byDate[d.Date] = d.DashboardCounts
	}

	first := utcDate(window.From)
	last := utcDate(window.To.Add(-time.Nanosecond)) // the window is half-open
	trend := []domain.DailyActivity{}
	for day := first; !day.After(last); day = day.AddDate(0, 0, 1) {
		date := day.Format(domain.DashboardDateLayout)
		counts := byDate[date]
		delete(byDate, date)
		trend = append(trend, domain.DailyActivity{
			Date:             date,
			EventCount:       counts.EventCount,
			UniqueActorCount: counts.UniqueActorCount,
			SessionCount:     counts.SessionCount,
			FailedEventCount: counts.FailedEventCount,
		})
	}
	if len(byDate) > 0 {
		// The store filters on the same window, so this means the store and
		// the service disagree about day bucketing.
		return nil, fmt.Errorf("dashboard store returned %d day(s) outside the window", len(byDate))
	}
	return trend, nil
}

func utcDate(t time.Time) time.Time {
	y, m, d := t.UTC().Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}
