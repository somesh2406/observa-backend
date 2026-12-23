package service

import (
	"context"
	"errors"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

// ActorService answers "what has this actor done".
type ActorService struct {
	actors     ActorStore
	sessions   SessionStore
	activities ActivityStore
	opts       Options
}

func NewActorService(actors ActorStore, sessions SessionStore, activities ActivityStore, opts Options) *ActorService {
	return &ActorService{actors: actors, sessions: sessions, activities: activities, opts: opts}
}

// ActorListParams are the caller-supplied actor listing filters.
type ActorListParams struct {
	PageParams
	TimeParams
	Query       string // actor_id prefix
	HasSessions *bool
}

// ListActors returns actors seen inside the time window, most recently
// active first by default. Summaries cover only events inside the window,
// which always applies (default_time_range, at most max_time_range) because
// the listing aggregates the tenant's events.
func (s *ActorService) ListActors(ctx context.Context, params ActorListParams) (domain.Page[domain.ActorSummary], error) {
	var empty domain.Page[domain.ActorSummary]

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
	if err := validateOptionalIdentifier("q", params.Query); err != nil {
		return empty, err
	}

	hasSessions := ""
	if params.HasSessions != nil {
		hasSessions = "false"
		if *params.HasSessions {
			hasSessions = "true"
		}
	}
	parts := append([]string{params.Query, hasSessions, string(order)}, params.TimeParams.fingerprintParts()...)
	fingerprint := domain.Fingerprint(tenant, domain.OpListActors, parts...)

	cursor, err := decodeCursor(params.Cursor, domain.OpListActors, fingerprint)
	if err != nil {
		return empty, err
	}

	var window domain.TimeWindow
	if cursor != nil {
		w, err := s.opts.cursorWindow(cursor, true)
		if err != nil {
			return empty, err
		}
		if w == nil {
			return empty, domain.ErrInvalidCursor
		}
		window = *w
	} else if window, err = s.opts.boundedWindow(params.TimeParams, s.opts.now()); err != nil {
		return empty, err
	}

	q := domain.ActorListQuery{
		Tenant:        tenant,
		Window:        window,
		ActorIDPrefix: params.Query,
		HasSessions:   params.HasSessions,
		Order:         order,
		Limit:         limit + 1,
	}
	if cursor != nil {
		position := cursor.Position()
		q.After = &position
	}

	items, err := s.actors.ListActors(ctx, q)
	if err != nil {
		return empty, err
	}
	page := buildPage(items, limit, func(a domain.ActorSummary) domain.Cursor {
		return domain.NewCursor(domain.OpListActors, fingerprint,
			domain.Position{Time: a.LastActivityAt, Key: a.ActorID}).WithWindow(window)
	})
	page.Window = &window
	return page, nil
}

// GetActor returns the actor's all-time summary, latest activity and most
// recent session. It issues at most three bounded, actor-scoped queries.
//
// The most recent session is reported with its derived status; it is not
// necessarily active (the contract has no session-end signal).
func (s *ActorService) GetActor(ctx context.Context, actorID string) (*domain.ActorDetail, error) {
	tenant, err := domain.TenantFrom(ctx)
	if err != nil {
		return nil, err
	}
	if err := validateIdentifier("actor_id", actorID); err != nil {
		return nil, err
	}

	agg, err := s.actors.GetActor(ctx, tenant, actorID)
	if err != nil {
		return nil, err
	}

	detail := &domain.ActorDetail{
		Actor: domain.ActorInfo{
			ActorID:            actorID,
			TenantID:           tenant,
			SourceApplications: agg.SourceApplications,
		},
		ActivitySummary: domain.ActorActivity{
			FirstActivityAt:   agg.FirstActivityAt,
			LastActivityAt:    agg.LastActivityAt,
			ActivityBreakdown: agg.Breakdown,
		},
		SessionSummary: domain.ActorSessions{
			SessionCount:             agg.SessionCount,
			ActivitiesWithoutSession: agg.ActivitiesWithoutSession,
		},
	}

	recent, err := s.activities.ListActivities(ctx, domain.ActivityQuery{
		Tenant: tenant,
		Filter: domain.ActivityFilter{ActorID: actorID},
		Order:  domain.Descending,
		Limit:  1,
	})
	if err != nil {
		return nil, err
	}
	if len(recent) > 0 {
		detail.MostRecentActivity = &recent[0]
	}

	if agg.LatestSessionID != "" {
		session, err := s.sessions.GetSession(ctx, tenant, agg.LatestSessionID)
		switch {
		case errors.Is(err, domain.ErrNotFound):
			// Not expected: the session id came from the same table.
		case err != nil:
			return nil, err
		default:
			summary := session.Summary
			summary.Derive(s.opts.now(), s.opts.SessionInactivity)
			detail.MostRecentSession = &summary
		}
	}
	return detail, nil
}

// ListActorActivities returns the actor's events across sessions, newest
// first by default. An unknown actor yields an empty page.
func (s *ActorService) ListActorActivities(ctx context.Context, actorID string, params ActivityParams) (domain.Page[domain.Activity], error) {
	if err := validateIdentifier("actor_id", actorID); err != nil {
		return domain.Page[domain.Activity]{}, err
	}
	return listActivities(ctx, s.activities, s.opts, domain.ActivityFilter{ActorID: actorID}, params, domain.Descending)
}
