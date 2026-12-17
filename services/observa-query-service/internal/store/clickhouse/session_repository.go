package clickhouse

import (
	"context"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

// SessionRepository reconstructs sessions by aggregating the events that
// carry a session_id. There is no session table.
type SessionRepository struct{ client *Client }

func NewSessionRepository(client *Client) *SessionRepository {
	return &SessionRepository{client: client}
}

// sessionIdentityColumns aggregate one session. The session's actor is the
// user_id of its latest event that has one (sessions commonly begin
// before login, so earlier events may have no user_id).
var sessionIdentityColumns = `
    argMaxIf(user_id, event_time, user_id != '') AS latest_actor_id,
    uniqExactIf(user_id, user_id != '') AS actor_count,
    arraySort(groupUniqArray(` + listedValues + `)(event_source)) AS source_applications,
    arraySort(groupUniqArrayIf(` + listedValues + `)(business_application_id, business_application_id != '')) AS application_ids,
    min(event_time) AS started_at,
    max(event_time) AS last_activity_at`

// sessionCountColumns are the counts shown in session listings; the
// detail query uses the fuller breakdownColumns instead.
const sessionCountColumns = `
    uniqExact(dedup_key) AS activity_count,
    uniqExactIf(dedup_key, outcome = 'failed') AS failure_count`

type sessionIdentityRow struct {
	LatestActorID      string    `json:"latest_actor_id"`
	ActorCount         uint64    `json:"actor_count"`
	SourceApplications []string  `json:"source_applications"`
	ApplicationIDs     []string  `json:"application_ids"`
	StartedAt          time.Time `json:"started_at"`
	LastActivityAt     time.Time `json:"last_activity_at"`
}

type sessionRow struct {
	sessionIdentityRow
	SessionID     string `json:"session_id"`
	ActivityCount uint64 `json:"activity_count"`
	FailureCount  uint64 `json:"failure_count"`
}

func (row sessionIdentityRow) toDomain(sessionID string, activities, failures uint64) domain.SessionSummary {
	return domain.SessionSummary{
		SessionID:          sessionID,
		ActorID:            optional(row.LatestActorID),
		ActorCount:         row.ActorCount,
		SourceApplications: nonNil(row.SourceApplications),
		ApplicationIDs:     nonNil(row.ApplicationIDs),
		StartedAt:          row.StartedAt.UTC(),
		LastActivityAt:     row.LastActivityAt.UTC(),
		ActivityCount:      activities,
		FailureCount:       failures,
	}
}

// ListSessions returns up to q.Limit session summaries in keyset order.
// When q.Window is set, only events inside it are aggregated.
func (r *SessionRepository) ListSessions(ctx context.Context, q domain.SessionListQuery) ([]domain.SessionSummary, error) {
	b := newBuilder(q.Tenant)
	b.where = append(b.where, "session_id != ''")
	if q.Window != nil {
		b.window(&q.Window.From, &q.Window.To)
	}
	if q.SessionIDPrefix != "" {
		b.where = append(b.where, "startsWith(session_id, "+b.bind("session_prefix", "String", q.SessionIDPrefix)+")")
	}
	if q.ActorID != "" {
		// Sessions in which the actor appears, aggregated over all of
		// their events (including events before the actor was known).
		// The subquery is tenant-scoped and uses the user_id bloom filter.
		sub := "SELECT session_id FROM " + r.client.Table() +
			" WHERE tenant_id = {tenant_id:String} AND user_id = " + b.bind("actor_id", "String", q.ActorID) +
			" AND session_id != ''"
		if q.Window != nil {
			sub += " AND event_time >= {window_from:" + dateTimeType + "} AND event_time < {window_to:" + dateTimeType + "}"
		}
		b.where = append(b.where, "session_id IN ("+sub+")")
	}

	if q.SourceApplication != "" {
		b.having = append(b.having, "countIf(event_source = "+b.bind("source_application", "String", q.SourceApplication)+") > 0")
	}
	switch q.Status {
	case domain.SessionActive:
		b.having = append(b.having, "last_activity_at > "+b.bindTime("active_since", q.ActiveSince))
	case domain.SessionInactive:
		b.having = append(b.having, "last_activity_at <= "+b.bindTime("active_since", q.ActiveSince))
	}

	sortColumn := "last_activity_at"
	if q.Sort == domain.SessionSortStartedAt {
		sortColumn = "started_at"
	}
	if q.After != nil {
		b.having = append(b.having, b.keyset(sortColumn, "session_id", "String", q.Order, *q.After))
	}

	dir := direction(q.Order)
	sql := "SELECT\n    session_id," + sessionIdentityColumns + "," + sessionCountColumns + "\nFROM " + r.client.Table() + b.whereSQL() +
		"\nGROUP BY session_id" + b.havingSQL() +
		"\nORDER BY " + sortColumn + " " + dir + ", session_id " + dir + b.limitSQL(q.Limit)

	rows, err := query[sessionRow](ctx, r.client, statement{op: "list_sessions", sql: sql, params: b.params})
	if err != nil {
		return nil, err
	}
	sessions := make([]domain.SessionSummary, 0, len(rows))
	for _, row := range rows {
		sessions = append(sessions, row.sessionIdentityRow.toDomain(row.SessionID, row.ActivityCount, row.FailureCount))
	}
	return sessions, nil
}

type sessionDetailRow struct {
	sessionIdentityRow
	breakdownRow
	SourceIDs []string `json:"source_ids"`
}

// GetSession aggregates every event of one session. It returns
// domain.ErrNotFound when the tenant has no event with that session_id.
func (r *SessionRepository) GetSession(ctx context.Context, tenant domain.TenantID, sessionID string) (*domain.SessionAggregate, error) {
	b := newBuilder(tenant)
	b.where = append(b.where, "session_id = "+b.bind("session_id", "String", sessionID))

	sql := "SELECT" + sessionIdentityColumns + "," +
		"\n    arraySort(groupUniqArray(" + listedValues + ")(source_id)) AS source_ids," + breakdownColumns +
		"\nFROM " + r.client.Table() + b.whereSQL()

	rows, err := query[sessionDetailRow](ctx, r.client, statement{op: "get_session", sql: sql, params: b.params})
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 || rows[0].breakdownRow.ActivityCount == 0 {
		return nil, domain.ErrNotFound
	}
	row := rows[0]
	return &domain.SessionAggregate{
		Summary:   row.sessionIdentityRow.toDomain(sessionID, row.ActivityCount, row.OutcomeFailed),
		Breakdown: row.breakdownRow.toDomain(),
		SourceIDs: nonNil(row.SourceIDs),
	}, nil
}
