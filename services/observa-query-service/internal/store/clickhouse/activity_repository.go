package clickhouse

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/observa-platform/observa/libs/eventcontract"
	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

// ActivityRepository reads individual events.
type ActivityRepository struct{ client *Client }

func NewActivityRepository(client *Client) *ActivityRepository {
	return &ActivityRepository{client: client}
}

// activityColumns are the stored columns an activity record needs. The
// raw event is not returned; only data.attributes, data.error and
// data.producer_version are extracted from it server-side.
const activityColumns = `
    event_id,
    event_type,
    event_name,
    outcome,
    event_subject,
    event_time,
    received_at,
    user_id,
    session_id,
    business_application_id,
    event_source,
    source_id,
    request_id,
    trace_id,
    span_id,
    JSONExtract(event_json, 'data', 'producer_version', 'Nullable(String)') AS producer_version,
    JSONExtractRaw(event_json, 'data', 'error') AS error_json,
    JSONExtractRaw(event_json, 'data', 'attributes') AS attributes_json,
    dedup_key`

type activityRow struct {
	EventID               string    `json:"event_id"`
	EventType             string    `json:"event_type"`
	EventName             string    `json:"event_name"`
	Outcome               string    `json:"outcome"`
	EventSubject          string    `json:"event_subject"`
	EventTime             time.Time `json:"event_time"`
	ReceivedAt            time.Time `json:"received_at"`
	UserID                string    `json:"user_id"`
	SessionID             string    `json:"session_id"`
	BusinessApplicationID string    `json:"business_application_id"`
	EventSource           string    `json:"event_source"`
	SourceID              string    `json:"source_id"`
	RequestID             string    `json:"request_id"`
	TraceID               string    `json:"trace_id"`
	SpanID                string    `json:"span_id"`
	ProducerVersion       *string   `json:"producer_version"`
	ErrorJSON             string    `json:"error_json"`
	AttributesJSON        string    `json:"attributes_json"`
	DedupKey              string    `json:"dedup_key"`
}

// ListActivities returns up to q.Limit events in keyset order.
func (r *ActivityRepository) ListActivities(ctx context.Context, q domain.ActivityQuery) ([]domain.Activity, error) {
	if q.Filter.ActorID == "" && q.Filter.SessionID == "" {
		return nil, errors.New("activity query requires an actor or session scope")
	}

	b := newBuilder(q.Tenant)
	f := q.Filter
	if f.ActorID != "" {
		b.where = append(b.where, "user_id = "+b.bind("actor_id", "String", f.ActorID))
	}
	if f.SessionID != "" {
		b.where = append(b.where, "session_id = "+b.bind("session_id", "String", f.SessionID))
	}
	if f.ApplicationID != "" {
		b.where = append(b.where, "business_application_id = "+b.bind("application_id", "String", f.ApplicationID))
	}
	if f.Category != "" {
		b.where = append(b.where, "event_type = "+b.bind("event_type", "String", f.Category.EventType()))
	}
	if f.Outcome != "" {
		b.where = append(b.where, "outcome = "+b.bind("outcome", "String", string(f.Outcome)))
	}
	if f.EventName != "" {
		b.where = append(b.where, "event_name = "+b.bind("event_name", "String", f.EventName))
	}
	b.window(f.From, f.To)
	if q.After != nil {
		b.where = append(b.where, b.keyset("event_time", "dedup_key", "String", q.Order, *q.After))
	}

	table := r.client.Table()
	dir := direction(q.Order)
	where := b.whereSQL()
	order := "\nORDER BY event_time " + dir + ", dedup_key " + dir
	limit := b.limitSQL(q.Limit)

	sql := "SELECT" + activityColumns + "\nFROM " + table + where
	if f.SessionID == "" {
		// Actor-scoped pages: an actor's history is unbounded, and sorting
		// it with event_json attached read every one of the actor's raw
		// events per page. The page's dedup_keys are chosen first from
		// narrow columns; full rows are then fetched by dedup_key, which is
		// in the sorting key. Session-scoped pages are small, and the
		// direct query measured faster for them.
		page := "SELECT dedup_key\n  FROM " + table + where + order + "\n  LIMIT 1 BY dedup_key" + limit
		sql += "\n  AND dedup_key IN (\n  " + page + ")"
	}
	// version DESC keeps the copy ReplacingMergeTree would keep.
	sql += order + ", version DESC" + "\nLIMIT 1 BY dedup_key" + limit

	rows, err := query[activityRow](ctx, r.client, statement{op: "list_activities", sql: sql, params: b.params})
	if err != nil {
		return nil, err
	}
	activities := make([]domain.Activity, 0, len(rows))
	for _, row := range rows {
		activities = append(activities, row.toDomain())
	}
	return activities, nil
}

func (row activityRow) toDomain() domain.Activity {
	activity := domain.Activity{
		EventID:           row.EventID,
		EventType:         row.EventType,
		EventName:         row.EventName,
		Outcome:           optional(row.Outcome),
		Subject:           optional(row.EventSubject),
		OccurredAt:        row.EventTime.UTC(),
		ReceivedAt:        row.ReceivedAt.UTC(),
		ActorID:           optional(row.UserID),
		SessionID:         optional(row.SessionID),
		ApplicationID:     optional(row.BusinessApplicationID),
		SourceApplication: row.EventSource,
		SourceID:          row.SourceID,
		RequestID:         optional(row.RequestID),
		TraceID:           optional(row.TraceID),
		SpanID:            optional(row.SpanID),
		ProducerVersion:   row.ProducerVersion,
		Position:          domain.Position{Time: row.EventTime.UTC(), Key: row.DedupKey},
	}
	if category, ok := domain.CategoryForEventType(row.EventType); ok {
		activity.Category = &category
	}
	if row.AttributesJSON != "" && json.Valid([]byte(row.AttributesJSON)) {
		activity.Attributes = json.RawMessage(row.AttributesJSON)
	}
	if row.ErrorJSON != "" {
		// Stored events were validated against the contract on ingestion,
		// so data.error decodes into the contract's own type.
		var contractError eventcontract.EventError
		if err := json.Unmarshal([]byte(row.ErrorJSON), &contractError); err == nil {
			activity.Error = &domain.ActivityError{
				Code:     contractError.Code,
				Category: contractError.Category,
				Message:  contractError.Message,
			}
		}
	}
	return activity
}
