package service

import (
	"context"
	"fmt"
	"unicode/utf8"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

// maxSourceLength is the event contract's limit for the CloudEvents source,
// which is stored as event_source and filtered as source_application.
const maxSourceLength = 512

// SessionService answers "what happened during this session".
type SessionService struct {
	sessions   SessionStore
	activities ActivityStore
	opts       Options
}

func NewSessionService(sessions SessionStore, activities ActivityStore, opts Options) *SessionService {
	return &SessionService{sessions: sessions, activities: activities, opts: opts}
}

// SessionListParams are the caller-supplied session listing filters.
type SessionListParams struct {
	PageParams
	TimeParams
	Sort              string
	Query             string // session_id prefix
	ActorID           string
	SourceApplication string
	Status            string
}

// ListSessions returns session summaries ordered by last activity (default)
// or start time, newest first by default.
//
// Window semantics: summaries aggregate only the events inside the window.
// Without an actor_id the listing scans the tenant, so a window is always
// applied (default_time_range, at most max_time_range). With an actor_id
// the listing is bounded by the actor and the window is optional.
//
// The window and the reference time for status are frozen into the cursor,
// so every page of one listing uses the same bounds.
func (s *SessionService) ListSessions(ctx context.Context, params SessionListParams) (domain.Page[domain.SessionSummary], error) {
	var empty domain.Page[domain.SessionSummary]

	tenant, err := domain.TenantFrom(ctx)
	if err != nil {
		return empty, err
	}
	limit, err := s.opts.limit(params.Limit)
	if err != nil {
		return empty, err
	}
	order, err := parseOrder(params.Order, domain.Descending)
	if err != nil {
		return empty, err
	}
	sort := domain.SessionSortLastActivityAt
	switch params.Sort {
	case "", string(domain.SessionSortLastActivityAt):
	case string(domain.SessionSortStartedAt):
		sort = domain.SessionSortStartedAt
	default:
		return empty, domain.Invalid("sort", "must be started_at or last_activity_at")
	}
	if err := validateOptionalIdentifier("actor_id", params.ActorID); err != nil {
		return empty, err
	}
	if err := validateOptionalIdentifier("q", params.Query); err != nil {
		return empty, err
	}
	if params.SourceApplication != "" && utf8.RuneCountInString(params.SourceApplication) > maxSourceLength {
		return empty, domain.Invalid("source_application", fmt.Sprintf("must be at most %d characters", maxSourceLength))
	}
	var status domain.SessionStatus
	if params.Status != "" {
		var ok bool
		if status, ok = domain.ParseSessionStatus(params.Status); !ok {
			return empty, domain.Invalid("status", "must be active or inactive")
		}
	}

	parts := append([]string{
		params.ActorID, params.Query, params.SourceApplication, string(status), string(sort), string(order),
	}, params.TimeParams.fingerprintParts()...)
	fingerprint := domain.Fingerprint(tenant, domain.OpListSessions, parts...)

	cursor, err := decodeCursor(params.Cursor, domain.OpListSessions, fingerprint)
	if err != nil {
		return empty, err
	}

	asOf := s.opts.now()
	var window *domain.TimeWindow
	if cursor != nil {
		if asOf, err = cursorAsOf(cursor, asOf); err != nil {
			return empty, err
		}
		if window, err = s.opts.cursorWindow(cursor, params.ActorID == ""); err != nil {
			return empty, err
		}
		if window == nil && params.ActorID == "" {
			return empty, domain.ErrInvalidCursor
		}
	} else if params.ActorID == "" {
		w, err := s.opts.boundedWindow(params.TimeParams, asOf)
		if err != nil {
			return empty, err
		}
		window = &w
	} else {
		if window, err = optionalWindow(params.TimeParams, asOf); err != nil {
			return empty, err
		}
	}

	q := domain.SessionListQuery{
		Tenant:            tenant,
		Window:            window,
		ActorID:           params.ActorID,
		SessionIDPrefix:   params.Query,
		SourceApplication: params.SourceApplication,
		Status:            status,
		ActiveSince:       asOf.Add(-s.opts.SessionInactivity),
		Sort:              sort,
		Order:             order,
		Limit:             limit + 1,
	}
	if cursor != nil {
		position := cursor.Position()
		q.After = &position
	}

	items, err := s.sessions.ListSessions(ctx, q)
	if err != nil {
		return empty, err
	}
	for i := range items {
		items[i].Derive(asOf, s.opts.SessionInactivity)
	}

	page := buildPage(items, limit, func(item domain.SessionSummary) domain.Cursor {
		sortTime := item.LastActivityAt
		if sort == domain.SessionSortStartedAt {
			sortTime = item.StartedAt
		}
		c := domain.NewCursor(domain.OpListSessions, fingerprint, domain.Position{Time: sortTime, Key: item.SessionID}).WithAsOf(asOf)
		if window != nil {
			c = c.WithWindow(*window)
		}
		return c
	})
	page.Window = window
	return page, nil
}

// ListActorSessions returns the sessions in which the actor appears, each
// aggregated over all of its events (or the events in the optional window).
// An unknown actor yields an empty page.
func (s *SessionService) ListActorSessions(ctx context.Context, actorID string, params SessionListParams) (domain.Page[domain.SessionSummary], error) {
	if err := validateIdentifier("actor_id", actorID); err != nil {
		return domain.Page[domain.SessionSummary]{}, err
	}
	if params.ActorID != "" {
		return domain.Page[domain.SessionSummary]{}, domain.Invalid("actor_id", "is given by the path")
	}
	params.ActorID = actorID
	return s.ListSessions(ctx, params)
}

// GetSession returns the session's identity, time boundaries and activity
// summary, aggregated over all of its events.
func (s *SessionService) GetSession(ctx context.Context, sessionID string) (*domain.SessionDetail, error) {
	tenant, err := domain.TenantFrom(ctx)
	if err != nil {
		return nil, err
	}
	if err := validateIdentifier("session_id", sessionID); err != nil {
		return nil, err
	}
	agg, err := s.sessions.GetSession(ctx, tenant, sessionID)
	if err != nil {
		return nil, err
	}
	summary := agg.Summary
	summary.Derive(s.opts.now(), s.opts.SessionInactivity)

	return &domain.SessionDetail{
		Session: domain.SessionInfo{
			SessionID:          summary.SessionID,
			TenantID:           tenant,
			ActorID:            summary.ActorID,
			ActorCount:         summary.ActorCount,
			ActorIDs:           summary.ActorIDs,
			SourceApplications: summary.SourceApplications,
			SourceIDs:          agg.SourceIDs,
			ApplicationIDs:     summary.ApplicationIDs,
			Status:             summary.Status,
		},
		TimeBoundaries: domain.TimeBoundaries{
			StartedAt:      summary.StartedAt,
			LastActivityAt: summary.LastActivityAt,
			DurationMS:     summary.DurationMS,
		},
		ActivitySummary: agg.Breakdown,
	}, nil
}

// ListSessionActivities returns the session's events, oldest first by
// default, so the journey reads in chronological order. An unknown session
// yields an empty page rather than 404, avoiding an extra aggregation on
// every page request.
func (s *SessionService) ListSessionActivities(ctx context.Context, sessionID string, params ActivityParams) (domain.Page[domain.Activity], error) {
	if err := validateIdentifier("session_id", sessionID); err != nil {
		return domain.Page[domain.Activity]{}, err
	}
	if params.SessionID != "" {
		return domain.Page[domain.Activity]{}, domain.Invalid("session_id", "is given by the path")
	}
	return listActivities(ctx, s.activities, s.opts, domain.ActivityFilter{SessionID: sessionID}, params, domain.Ascending)
}
