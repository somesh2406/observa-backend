package clickhouse

import (
	"context"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

// ActorRepository reconstructs actors by aggregating events on user_id.
// There is no actor table; an actor exists when at least one event of the
// tenant carries its user_id.
type ActorRepository struct{ client *Client }

func NewActorRepository(client *Client) *ActorRepository {
	return &ActorRepository{client: client}
}

type actorRow struct {
	UserID          string    `json:"user_id"`
	FirstActivityAt time.Time `json:"first_activity_at"`
	LastActivityAt  time.Time `json:"last_activity_at"`
	ActivityCount   uint64    `json:"activity_count"`
	SessionCount    uint64    `json:"session_count"`
	FailureCount    uint64    `json:"failure_count"`
}

// ListActors returns up to q.Limit actors ordered by last activity, with
// summaries computed over events inside q.Window.
//
// Like ListSessions it runs in two phases within one statement: a ranking
// subquery groups the window's rows by user_id with only max/countIf,
// applies filters, keyset and order, and returns the page's actor ids; the
// outer query computes the uniqExact counts for those actors only.
func (r *ActorRepository) ListActors(ctx context.Context, q domain.ActorListQuery) ([]domain.ActorSummary, error) {
	table := r.client.Table()
	b := newBuilder(q.Tenant)
	b.where = append(b.where, "user_id != ''")
	b.window(&q.Window.From, &q.Window.To)
	if q.ActorIDPrefix != "" {
		b.where = append(b.where, "startsWith(user_id, "+b.bind("actor_prefix", "String", q.ActorIDPrefix)+")")
	}
	if q.HasSessions != nil {
		if *q.HasSessions {
			b.having = append(b.having, "countIf(session_id != '') > 0")
		} else {
			b.having = append(b.having, "countIf(session_id != '') = 0")
		}
	}
	if q.After != nil {
		b.having = append(b.having, b.keyset("max(event_time)", "user_id", "String", q.Order, *q.After))
	}

	dir := direction(q.Order)
	rank := "SELECT user_id\n  FROM " + table + b.whereSQL() +
		"\n  GROUP BY user_id" + b.havingSQL() +
		"\n  ORDER BY max(event_time) " + dir + ", user_id " + dir + b.limitSQL(q.Limit)

	sql := `SELECT
    user_id,
    min(event_time) AS first_activity_at,
    max(event_time) AS last_activity_at,
    uniqExact(dedup_key) AS activity_count,
    uniqExactIf(session_id, session_id != '') AS session_count,
    uniqExactIf(dedup_key, outcome = 'failed') AS failure_count
FROM ` + table + b.whereSQL() + "\n  AND user_id IN (\n  " + rank + ")" +
		"\nGROUP BY user_id" +
		"\nORDER BY last_activity_at " + dir + ", user_id " + dir

	rows, err := query[actorRow](ctx, r.client, statement{op: "list_actors", sql: sql, params: b.params})
	if err != nil {
		return nil, err
	}
	actors := make([]domain.ActorSummary, 0, len(rows))
	for _, row := range rows {
		actors = append(actors, domain.ActorSummary{
			ActorID:         row.UserID,
			FirstActivityAt: row.FirstActivityAt.UTC(),
			LastActivityAt:  row.LastActivityAt.UTC(),
			ActivityCount:   row.ActivityCount,
			SessionCount:    row.SessionCount,
			FailureCount:    row.FailureCount,
		})
	}
	return actors, nil
}

type actorDetailRow struct {
	breakdownRow
	FirstActivityAt          time.Time `json:"first_activity_at"`
	LastActivityAt           time.Time `json:"last_activity_at"`
	SessionCount             uint64    `json:"session_count"`
	ActivitiesWithoutSession uint64    `json:"activities_without_session"`
	LatestSessionID          string    `json:"latest_session_id"`
	SourceApplications       []string  `json:"source_applications"`
}

// GetActor aggregates all events of one actor. It returns
// domain.ErrNotFound when the tenant has no event with that user_id.
func (r *ActorRepository) GetActor(ctx context.Context, tenant domain.TenantID, actorID string) (*domain.ActorAggregate, error) {
	b := newBuilder(tenant)
	b.where = append(b.where, "user_id = "+b.bind("actor_id", "String", actorID))

	sql := `SELECT
    min(event_time) AS first_activity_at,
    max(event_time) AS last_activity_at,
    uniqExactIf(session_id, session_id != '') AS session_count,
    uniqExactIf(dedup_key, session_id = '') AS activities_without_session,
    argMaxIf(session_id, ` + latestOrder + `, session_id != '') AS latest_session_id,
    ` + boundedList + `(` + listedValues + `)(event_source) AS source_applications,` + breakdownColumns + `
FROM ` + r.client.Table() + b.whereSQL()

	rows, err := query[actorDetailRow](ctx, r.client, statement{op: "get_actor", sql: sql, params: b.params})
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 || rows[0].ActivityCount == 0 {
		return nil, domain.ErrNotFound
	}
	row := rows[0]
	return &domain.ActorAggregate{
		FirstActivityAt:          row.FirstActivityAt.UTC(),
		LastActivityAt:           row.LastActivityAt.UTC(),
		SessionCount:             row.SessionCount,
		ActivitiesWithoutSession: row.ActivitiesWithoutSession,
		Breakdown:                row.breakdownRow.toDomain(),
		SourceApplications:       nonNil(row.SourceApplications),
		LatestSessionID:          row.LatestSessionID,
	}, nil
}
