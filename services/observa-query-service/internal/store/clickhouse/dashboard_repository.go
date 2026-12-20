package clickhouse

import (
	"context"
	"fmt"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

// DashboardRepository aggregates a tenant's events over a time window for
// the dashboard overview.
type DashboardRepository struct{ client *Client }

func NewDashboardRepository(client *Client) *DashboardRepository {
	return &DashboardRepository{client: client}
}

type dashboardRow struct {
	// Day is the UTC date of a daily row, and null on the window total row.
	Day              *string `json:"day"`
	EventCount       uint64  `json:"event_count"`
	UniqueActorCount uint64  `json:"unique_actor_count"`
	SessionCount     uint64  `json:"session_count"`
	breakdownRow
}

func (r dashboardRow) counts() domain.DashboardCounts {
	return domain.DashboardCounts{
		EventCount:       r.EventCount,
		UniqueActorCount: r.UniqueActorCount,
		SessionCount:     r.SessionCount,
		FailedEventCount: r.OutcomeFailed,
	}
}

// Overview returns the window totals, the per-day counts of the days that
// have events (ascending), and the category and outcome breakdowns, all in
// one statement.
//
// The inner query reduces the window's rows to one canonical row per
// logical event: for every dedup_key, the copy with the highest version,
// which is the copy ReplacingMergeTree(version) keeps after merging. Each
// event therefore falls into exactly one day, category and outcome, and
// the breakdowns and daily counts add up to the total even while unmerged
// replays with differing content exist. Only the columns needed for the
// counts are read; event_json is not.
//
// The outer query aggregates the canonical rows twice in one pass with
// GROUPING SETS: by day, and over the whole window (the row whose day is
// null under group_by_use_nulls). Distinct actors and sessions cannot be
// summed from daily counts, so the window total needs its own grouping.
//
// Days are Date32 so that the whole storable range (1900-2262) buckets
// correctly; Date saturates before 1970.
func (r *DashboardRepository) Overview(ctx context.Context, q domain.DashboardQuery) (*domain.DashboardAggregate, error) {
	b := newBuilder(q.Tenant)
	b.window(&q.Window.From, &q.Window.To)

	sql := `SELECT
    toString(day) AS day,
    count() AS event_count,
    uniqExactIf(user_id, user_id != '') AS unique_actor_count,
    uniqExactIf(session_id, session_id != '') AS session_count,
    countIf(outcome = 'succeeded') AS outcome_succeeded,
    countIf(outcome = 'failed') AS outcome_failed,
    countIf(outcome = 'denied') AS outcome_denied,
    countIf(outcome = 'cancelled') AS outcome_cancelled,
    countIf(outcome = 'unknown') AS outcome_unknown,
    countIf(outcome = '') AS outcome_unspecified,
    countIf(event_type = 'com.observa.user_action') AS category_user_action,
    countIf(event_type = 'com.observa.business_state') AS category_business_state,
    countIf(event_type = 'com.observa.technical_signal') AS category_technical_signal
FROM
(
    SELECT
        argMax(toDate32(event_time), version) AS day,
        argMax(event_type, version) AS event_type,
        argMax(outcome, version) AS outcome,
        argMax(user_id, version) AS user_id,
        argMax(session_id, version) AS session_id
    FROM ` + r.client.Table() + b.whereSQL() + `
    GROUP BY dedup_key
)
GROUP BY GROUPING SETS ((day), ())
ORDER BY day ASC
SETTINGS group_by_use_nulls = 1`

	rows, err := query[dashboardRow](ctx, r.client, statement{op: "dashboard_overview", sql: sql, params: b.params})
	if err != nil {
		return nil, err
	}

	agg := &domain.DashboardAggregate{Days: []domain.DashboardDay{}}
	totals := 0
	for _, row := range rows {
		if row.Day == nil {
			totals++
			agg.Totals = row.counts()
			breakdown := row.breakdownRow.toDomain()
			agg.Categories = breakdown.CategoryCounts
			agg.Outcomes = breakdown.OutcomeCounts
			continue
		}
		agg.Days = append(agg.Days, domain.DashboardDay{Date: *row.Day, DashboardCounts: row.counts()})
	}
	// An empty window yields no rows at all; anything else must contain
	// exactly one total row.
	if totals > 1 || (totals == 0 && len(agg.Days) > 0) {
		return nil, &QueryError{Op: "dashboard_overview", Kind: errQueryFailed,
			Cause: fmt.Errorf("expected one window total row, got %d", totals)}
	}
	return agg, nil
}
