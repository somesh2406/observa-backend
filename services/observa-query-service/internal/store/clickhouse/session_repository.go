package clickhouse

import (
	"context"
	"strings"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

// SessionRepository reconstructs sessions by aggregating the events that
// carry a session_id. There is no session table.
//
// A session is identified by (tenant_id, session_id). The event contract
// does not namespace session_id by source, so two producers of one tenant
// that emit the same session_id are reported as one session; source_ids
// and source_applications make such a collision visible.
type SessionRepository struct{ client *Client }

func NewSessionRepository(client *Client) *SessionRepository {
	return &SessionRepository{client: client}
}

// sessionIdentityColumns aggregate one session over the rows that satisfy
// cond ("" = every row read). The session's actor_id is the user_id of its
// latest event that has one, ordered by (event_time, dedup_key) (sessions
// commonly begin before login, so earlier events may have no user_id);
// actor_ids lists the MaxListedValues lexicographically smallest of its
// distinct actors, and actor_count counts all of them.
//
// latest_event_at deliberately ignores cond: session status is a property
// of the whole session, so a listing window that ends in the past must not
// make an ongoing session look inactive.
func sessionIdentityColumns(cond string) string {
	a := aggregator{cond: cond}
	return `
    ` + a.of("argMax", "", "user_id, "+latestOrder, "user_id != ''") + ` AS latest_actor_id,
    ` + a.of("uniqExact", "", "user_id", "user_id != ''") + ` AS actor_count,
    ` + a.of(boundedList, listedValues, "user_id", "user_id != ''") + ` AS actor_ids,
    ` + a.of(boundedList, listedValues, "event_source", "") + ` AS source_applications,
    ` + a.of(boundedList, listedValues, "business_application_id", "business_application_id != ''") + ` AS application_ids,
    ` + a.of("min", "", "event_time", "") + ` AS started_at,
    ` + a.of("max", "", "event_time", "") + ` AS last_activity_at,
    max(event_time) AS latest_event_at`
}

// sessionCountColumns are the counts shown in session listings; the
// detail query uses the fuller breakdownColumns instead.
func sessionCountColumns(cond string) string {
	a := aggregator{cond: cond}
	return `
    ` + a.of("uniqExact", "", "dedup_key", "") + ` AS activity_count,
    ` + a.of("uniqExact", "", "dedup_key", "outcome = 'failed'") + ` AS failure_count`
}

type sessionIdentityRow struct {
	LatestActorID      string    `json:"latest_actor_id"`
	ActorCount         uint64    `json:"actor_count"`
	ActorIDs           []string  `json:"actor_ids"`
	SourceApplications []string  `json:"source_applications"`
	ApplicationIDs     []string  `json:"application_ids"`
	StartedAt          time.Time `json:"started_at"`
	LastActivityAt     time.Time `json:"last_activity_at"`
	LatestEventAt      time.Time `json:"latest_event_at"`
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
		ActorIDs:           nonNil(row.ActorIDs),
		SourceApplications: nonNil(row.SourceApplications),
		ApplicationIDs:     nonNil(row.ApplicationIDs),
		StartedAt:          row.StartedAt.UTC(),
		LastActivityAt:     row.LastActivityAt.UTC(),
		ActivityCount:      activities,
		FailureCount:       failures,
		LatestEventAt:      row.LatestEventAt.UTC(),
	}
}

// ListSessions returns up to q.Limit session summaries in keyset order.
// When q.Window is set, summaries aggregate only the events inside it
// (status excepted, see sessionIdentityColumns).
//
// The statement has two phases. The inner ranking query groups the
// candidate rows by session_id with only min/max/countIf, applies the
// filters, keyset and order, and returns the page's session ids. The outer
// query computes the full summaries for those ids only. Building uniqExact
// and list states for every session of the window just to keep
// one page exhausted the per-query memory limit on large tenants.
func (r *SessionRepository) ListSessions(ctx context.Context, q domain.SessionListQuery) ([]domain.SessionSummary, error) {
	table := r.client.Table()
	b := newBuilder(q.Tenant)
	b.where = append(b.where, "session_id != ''")

	var windowCond string
	if q.Window != nil {
		preds := b.windowPredicates(&q.Window.From, &q.Window.To)
		b.where = append(b.where, preds...)
		windowCond = "(" + strings.Join(preds, " AND ") + ")"
	}
	if q.SessionIDPrefix != "" {
		b.where = append(b.where, "startsWith(session_id, "+b.bind("session_prefix", "String", q.SessionIDPrefix)+")")
	}
	if q.ActorID != "" {
		// Sessions in which the actor appears (inside the window, if any),
		// aggregated over all of their events, including those recorded
		// before the actor was known.
		sub := "SELECT session_id FROM " + table +
			" WHERE tenant_id = {tenant_id:String} AND user_id = " + b.bind("actor_id", "String", q.ActorID) +
			" AND session_id != ''"
		if windowCond != "" {
			sub += " AND " + windowCond
		}
		b.where = append(b.where, "session_id IN ("+sub+")")
	}
	if q.SourceApplication != "" {
		b.having = append(b.having, "countIf(event_source = "+b.bind("source_application", "String", q.SourceApplication)+") > 0")
	}

	// A session is active when any of its events is newer than ActiveSince.
	// Without a window the ranking query already sees every event of each
	// session. With a window it does not, so the active set is read
	// separately (one narrow, tenant-scoped scan) instead of comparing the
	// window-clipped last activity.
	if q.Status != "" {
		since := b.bindTime("active_since", q.ActiveSince)
		if q.Window == nil {
			if q.Status == domain.SessionActive {
				b.having = append(b.having, "max(event_time) > "+since)
			} else {
				b.having = append(b.having, "max(event_time) <= "+since)
			}
		} else {
			active := "SELECT session_id FROM " + table +
				" WHERE tenant_id = {tenant_id:String} AND session_id != '' AND event_time > " + since
			if q.Status == domain.SessionActive {
				b.where = append(b.where, "session_id IN ("+active+")")
			} else {
				b.where = append(b.where, "session_id NOT IN ("+active+")")
			}
		}
	}

	sortExpr, sortColumn := "max(event_time)", "last_activity_at"
	if q.Sort == domain.SessionSortStartedAt {
		sortExpr, sortColumn = "min(event_time)", "started_at"
	}
	if q.After != nil {
		b.having = append(b.having, b.keyset(sortExpr, "session_id", "String", q.Order, *q.After))
	}

	dir := direction(q.Order)
	rank := "SELECT session_id\n  FROM " + table + b.whereSQL() +
		"\n  GROUP BY session_id" + b.havingSQL() +
		"\n  ORDER BY " + sortExpr + " " + dir + ", session_id " + dir + b.limitSQL(q.Limit)

	sql := "SELECT\n    session_id," + sessionIdentityColumns(windowCond) + "," + sessionCountColumns(windowCond) +
		"\nFROM " + table +
		"\nWHERE tenant_id = {tenant_id:String}\n  AND session_id IN (\n  " + rank + ")" +
		"\nGROUP BY session_id" +
		"\nORDER BY " + sortColumn + " " + dir + ", session_id " + dir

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

	sql := "SELECT" + sessionIdentityColumns("") + "," +
		"\n    " + boundedList + "(" + listedValues + ")(source_id) AS source_ids," + breakdownColumns +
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
