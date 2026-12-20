package clickhouse

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

func dashboardQuery(tenant domain.TenantID) domain.DashboardQuery {
	return domain.DashboardQuery{Tenant: tenant, Window: domain.TimeWindow{
		From: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2026, 3, 4, 0, 0, 0, 5, time.UTC),
	}}
}

func TestDashboardQueryBindingAndShape(t *testing.T) {
	fake := &fakeClickHouse{respond: respondRows()}
	repo := NewDashboardRepository(newTestClient(t, fake))

	hostile := domain.TenantID("x' OR 1=1 --")
	if _, err := repo.Overview(context.Background(), dashboardQuery(hostile)); err != nil {
		t.Fatal(err)
	}
	got := fake.last()

	if strings.Contains(got.sql, string(hostile)) {
		t.Fatalf("the tenant must not appear in SQL text:\n%s", got.sql)
	}
	for k, v := range map[string]string{
		"param_tenant_id":   string(hostile),
		"param_window_from": "2026-03-01 00:00:00.000000000",
		"param_window_to":   "2026-03-04 00:00:00.000000005",
		"readonly":          "2",
		"max_memory_usage":  "1048576",
		"max_rows_to_read":  "1000",
		"log_comment":       "observa-query-service:dashboard_overview",
	} {
		if got.params.Get(k) != v {
			t.Errorf("%s = %q, want %q", k, got.params.Get(k), v)
		}
	}
	for _, fragment := range []string{
		"tenant_id = {tenant_id:String}",
		"event_time >= {window_from:DateTime64(9, 'UTC')}",
		"event_time < {window_to:DateTime64(9, 'UTC')}",
		// One canonical row per logical event: the copy ReplacingMergeTree keeps.
		"GROUP BY dedup_key",
		"argMax(toDate32(event_time), version) AS day",
		"argMax(event_type, version) AS event_type",
		"argMax(outcome, version) AS outcome",
		"argMax(user_id, version) AS user_id",
		"argMax(session_id, version) AS session_id",
		// Daily rows and the window total in one pass.
		"GROUP BY GROUPING SETS ((day), ())",
		"SETTINGS group_by_use_nulls = 1",
		"uniqExactIf(user_id, user_id != '') AS unique_actor_count",
		"uniqExactIf(session_id, session_id != '') AS session_count",
		"countIf(outcome = 'failed') AS outcome_failed",
		"countIf(outcome = '') AS outcome_unspecified",
		"countIf(event_type = 'com.observa.technical_signal') AS category_technical_signal",
		"ORDER BY day ASC",
	} {
		if !strings.Contains(got.sql, fragment) {
			t.Errorf("sql missing %q:\n%s", fragment, got.sql)
		}
	}
	if strings.Contains(got.sql, "event_json") || strings.Contains(got.sql, "SELECT *") {
		t.Error("the dashboard must not read raw events")
	}
	if n := len(fake.requests); n != 2 { // readiness probe + one statement
		t.Errorf("requests = %d, want one dashboard statement", n)
	}
}

func TestDashboardRowMapping(t *testing.T) {
	fake := &fakeClickHouse{respond: respondRows(
		`{"day":null,"event_count":5,"unique_actor_count":2,"session_count":3,"outcome_succeeded":2,"outcome_failed":1,"outcome_denied":1,"outcome_cancelled":0,"outcome_unknown":0,"outcome_unspecified":1,"category_user_action":2,"category_business_state":2,"category_technical_signal":1}`,
		`{"day":"2026-03-01","event_count":3,"unique_actor_count":1,"session_count":2,"outcome_succeeded":1,"outcome_failed":1,"outcome_denied":0,"outcome_cancelled":0,"outcome_unknown":0,"outcome_unspecified":1,"category_user_action":1,"category_business_state":1,"category_technical_signal":1}`,
		`{"day":"2026-03-03","event_count":2,"unique_actor_count":1,"session_count":1,"outcome_succeeded":1,"outcome_failed":0,"outcome_denied":1,"outcome_cancelled":0,"outcome_unknown":0,"outcome_unspecified":0,"category_user_action":1,"category_business_state":1,"category_technical_signal":0}`,
	)}
	repo := NewDashboardRepository(newTestClient(t, fake))

	agg, err := repo.Overview(context.Background(), dashboardQuery("t"))
	if err != nil {
		t.Fatal(err)
	}
	wantTotals := domain.DashboardCounts{EventCount: 5, UniqueActorCount: 2, SessionCount: 3, FailedEventCount: 1}
	if agg.Totals != wantTotals {
		t.Errorf("totals = %+v", agg.Totals)
	}
	if agg.Categories != (domain.CategoryCounts{UserAction: 2, BusinessState: 2, TechnicalSignal: 1}) {
		t.Errorf("categories = %+v", agg.Categories)
	}
	if agg.Outcomes != (domain.OutcomeCounts{Succeeded: 2, Failed: 1, Denied: 1, Unspecified: 1}) {
		t.Errorf("outcomes = %+v", agg.Outcomes)
	}
	if len(agg.Days) != 2 || agg.Days[0].Date != "2026-03-01" || agg.Days[1].Date != "2026-03-03" ||
		agg.Days[0].DashboardCounts != (domain.DashboardCounts{EventCount: 3, UniqueActorCount: 1, SessionCount: 2, FailedEventCount: 1}) {
		t.Errorf("days = %+v", agg.Days)
	}
}

func TestDashboardEmptyWindow(t *testing.T) {
	fake := &fakeClickHouse{respond: respondRows()}
	repo := NewDashboardRepository(newTestClient(t, fake))

	agg, err := repo.Overview(context.Background(), dashboardQuery("t"))
	if err != nil {
		t.Fatal(err)
	}
	if agg.Totals != (domain.DashboardCounts{}) || agg.Days == nil || len(agg.Days) != 0 ||
		agg.Categories != (domain.CategoryCounts{}) || agg.Outcomes != (domain.OutcomeCounts{}) {
		t.Errorf("empty window = %+v", agg)
	}
}

func TestDashboardRejectsInconsistentRows(t *testing.T) {
	day := `{"day":"2026-03-01","event_count":1}`
	total := `{"day":null,"event_count":1}`
	for name, rows := range map[string][]string{
		"days without a total": {day},
		"two totals":           {total, total, day},
	} {
		fake := &fakeClickHouse{respond: respondRows(rows...)}
		repo := NewDashboardRepository(newTestClient(t, fake))
		if _, err := repo.Overview(context.Background(), dashboardQuery("t")); !errors.Is(err, errQueryFailed) {
			t.Errorf("%s: err = %v, want a query failure", name, err)
		}
	}
}
