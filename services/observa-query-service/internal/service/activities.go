package service

import (
	"context"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

// ActivityParams are the caller-supplied activity filters.
type ActivityParams struct {
	PageParams
	TimeParams
	SessionID     string
	ApplicationID string
	Category      string
	Outcome       string
	EventName     string
}

// listActivities pages through the events of one actor or one session.
//
// Ordering is (event_time, dedup_key), which is total and stable: the
// cursor holds the last returned position and the next page starts
// strictly after it, so a stable data set is paged without duplicates or
// gaps. Events that arrive later are included only if they sort after the
// cursor position; ClickHouse offers no snapshot isolation across pages.
func listActivities(
	ctx context.Context,
	store ActivityStore,
	opts Options,
	scope domain.ActivityFilter,
	params ActivityParams,
	defaultOrder domain.SortOrder,
) (domain.Page[domain.Activity], error) {
	tenant, err := domain.TenantFrom(ctx)
	if err != nil {
		return domain.Page[domain.Activity]{}, err
	}
	limit, err := opts.limit(params.Limit)
	if err != nil {
		return domain.Page[domain.Activity]{}, err
	}
	order, err := parseOrder(params.Order, defaultOrder)
	if err != nil {
		return domain.Page[domain.Activity]{}, err
	}
	if err := params.TimeParams.validate(); err != nil {
		return domain.Page[domain.Activity]{}, err
	}

	filter := scope
	filter.From, filter.To = params.From, params.To
	if params.SessionID != "" {
		if err := validateIdentifier("session_id", params.SessionID); err != nil {
			return domain.Page[domain.Activity]{}, err
		}
		filter.SessionID = params.SessionID
	}
	if err := validateOptionalIdentifier("application_id", params.ApplicationID); err != nil {
		return domain.Page[domain.Activity]{}, err
	}
	filter.ApplicationID = params.ApplicationID
	if params.Category != "" {
		category, ok := domain.ParseCategory(params.Category)
		if !ok {
			return domain.Page[domain.Activity]{}, domain.Invalid("category", "must be one of user_action, business_state, technical_signal")
		}
		filter.Category = category
	}
	if params.Outcome != "" {
		outcome, ok := domain.ParseOutcome(params.Outcome)
		if !ok {
			return domain.Page[domain.Activity]{}, domain.Invalid("outcome", "must be one of succeeded, failed, denied, cancelled, unknown")
		}
		filter.Outcome = outcome
	}
	if params.EventName != "" {
		if !domain.ValidEventName(params.EventName) {
			return domain.Page[domain.Activity]{}, domain.Invalid("event_name", "must be a valid contract event name")
		}
		filter.EventName = params.EventName
	}

	parts := append([]string{
		filter.ActorID, filter.SessionID, filter.ApplicationID,
		string(filter.Category), string(filter.Outcome), filter.EventName, string(order),
	}, params.TimeParams.fingerprintParts()...)
	fingerprint := domain.Fingerprint(tenant, domain.OpListActivities, parts...)

	cursor, err := decodeCursor(params.Cursor, domain.OpListActivities, fingerprint)
	if err != nil {
		return domain.Page[domain.Activity]{}, err
	}

	q := domain.ActivityQuery{Tenant: tenant, Filter: filter, Order: order, Limit: limit + 1}
	if cursor != nil {
		position := cursor.Position()
		q.After = &position
	}

	items, err := store.ListActivities(ctx, q)
	if err != nil {
		return domain.Page[domain.Activity]{}, err
	}
	return buildPage(items, limit, func(a domain.Activity) domain.Cursor {
		return domain.NewCursor(domain.OpListActivities, fingerprint, a.Position)
	}), nil
}
