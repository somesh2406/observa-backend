// Package service implements the actor and session investigation use
// cases: request validation, defaulting, time windows, cursor pagination
// and orchestration of the store queries.
package service

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

// ActivityStore reads individual events.
type ActivityStore interface {
	ListActivities(ctx context.Context, q domain.ActivityQuery) ([]domain.Activity, error)
}

// SessionStore reconstructs sessions from events.
type SessionStore interface {
	ListSessions(ctx context.Context, q domain.SessionListQuery) ([]domain.SessionSummary, error)
	GetSession(ctx context.Context, tenant domain.TenantID, sessionID string) (*domain.SessionAggregate, error)
}

// ActorStore reconstructs actors from events.
type ActorStore interface {
	ListActors(ctx context.Context, q domain.ActorListQuery) ([]domain.ActorSummary, error)
	GetActor(ctx context.Context, tenant domain.TenantID, actorID string) (*domain.ActorAggregate, error)
}

// Options are the query policy settings.
type Options struct {
	DefaultLimit      int
	MaxLimit          int
	DefaultTimeRange  time.Duration
	MaxTimeRange      time.Duration
	SessionInactivity time.Duration
	// Now is the clock; nil means time.Now.
	Now func() time.Time
}

func (o Options) now() time.Time {
	if o.Now != nil {
		return o.Now().UTC()
	}
	return time.Now().UTC()
}

// Storable timestamp range of DateTime64(9, 'UTC').
var (
	minStoredTime = time.Date(1900, time.January, 1, 0, 0, 0, 0, time.UTC)
	maxStoredTime = time.Date(2262, time.April, 11, 23, 47, 16, 0, time.UTC)
)

// PageParams are the pagination parameters common to every listing.
// Zero values mean "use the default".
type PageParams struct {
	Limit  int
	Cursor string
	Order  string
}

// TimeParams is an optional caller-supplied [From, To) range.
type TimeParams struct {
	From *time.Time
	To   *time.Time
}

func (o Options) limit(requested int) (int, error) {
	if requested == 0 {
		return o.DefaultLimit, nil
	}
	if requested < 1 || requested > o.MaxLimit {
		return 0, domain.Invalid("limit", fmt.Sprintf("must be between 1 and %d", o.MaxLimit))
	}
	return requested, nil
}

func parseOrder(raw string, fallback domain.SortOrder) (domain.SortOrder, error) {
	switch raw {
	case "":
		return fallback, nil
	case string(domain.Ascending):
		return domain.Ascending, nil
	case string(domain.Descending):
		return domain.Descending, nil
	}
	return "", domain.Invalid("order", "must be asc or desc")
}

func (t TimeParams) validate() error {
	for name, v := range map[string]*time.Time{"from": t.From, "to": t.To} {
		if v != nil && (v.Before(minStoredTime) || v.After(maxStoredTime)) {
			return domain.Invalid(name, "is outside the supported timestamp range")
		}
	}
	if t.From != nil && t.To != nil && !t.From.Before(*t.To) {
		return domain.Invalid("from", "must be earlier than to")
	}
	return nil
}

// fingerprintParts renders the explicit time bounds for cursor binding.
func (t TimeParams) fingerprintParts() []string {
	render := func(v *time.Time) string {
		if v == nil {
			return ""
		}
		return strconv.FormatInt(v.UnixNano(), 10)
	}
	return []string{render(t.From), render(t.To)}
}

// boundedWindow resolves the window of an unscoped listing: a missing
// upper bound is now, a missing lower bound is DefaultTimeRange before the
// upper bound, and the result may not exceed MaxTimeRange.
func (o Options) boundedWindow(t TimeParams, now time.Time) (domain.TimeWindow, error) {
	if err := t.validate(); err != nil {
		return domain.TimeWindow{}, err
	}
	to := now
	if t.To != nil {
		to = t.To.UTC()
	}
	from := to.Add(-o.DefaultTimeRange)
	if t.From != nil {
		from = t.From.UTC()
	}
	if !from.Before(to) {
		return domain.TimeWindow{}, domain.Invalid("from", "must be earlier than to")
	}
	if to.Sub(from) > o.MaxTimeRange {
		return domain.TimeWindow{}, domain.Invalid("from", fmt.Sprintf("time range must not exceed %s", o.MaxTimeRange))
	}
	return domain.TimeWindow{From: from, To: to}, nil
}

// optionalWindow resolves the window of an actor-scoped listing: none when
// no bound is given, otherwise open bounds default to the storable range
// start and now.
func optionalWindow(t TimeParams, now time.Time) (*domain.TimeWindow, error) {
	if err := t.validate(); err != nil {
		return nil, err
	}
	if t.From == nil && t.To == nil {
		return nil, nil
	}
	w := domain.TimeWindow{From: minStoredTime, To: now}
	if t.From != nil {
		w.From = t.From.UTC()
	}
	if t.To != nil {
		w.To = t.To.UTC()
	}
	if !w.From.Before(w.To) {
		return nil, domain.Invalid("from", "must be earlier than to")
	}
	return &w, nil
}

// validateIdentifier applies the event contract's rule for context
// identifiers, so every stored actor, session and application id can be
// addressed (see domain.ValidContextIdentifier).
func validateIdentifier(field, value string) error {
	if !domain.ValidContextIdentifier(value) {
		return domain.Invalid(field, fmt.Sprintf("must be 1-%d characters", domain.MaxIdentifierLength))
	}
	return nil
}

func validateOptionalIdentifier(field, value string) error {
	if value == "" {
		return nil
	}
	return validateIdentifier(field, value)
}

// buildPage trims the look-ahead row and issues the next cursor.
// Stores are always asked for limit+1 rows; the extra row only signals
// that another page exists.
func buildPage[T any](items []T, limit int, cursorFor func(T) domain.Cursor) domain.Page[T] {
	hasMore := len(items) > limit
	if hasMore {
		items = items[:limit]
	}
	if items == nil {
		items = []T{}
	}
	page := domain.Page[T]{
		Data:       items,
		Pagination: domain.PageInfo{HasMore: hasMore, Limit: limit},
	}
	if hasMore {
		next := cursorFor(items[len(items)-1]).Encode()
		page.Pagination.NextCursor = &next
	}
	return page
}

// maxCursorClockSkew tolerates clock differences between service instances
// when a cursor issued by one is presented to another.
const maxCursorClockSkew = time.Minute

// cursorWindow returns the window frozen in c, or nil if it has none.
// Cursors are not signed, so a window read back from one is held to the
// same policy as a caller-supplied window: inside the storable range and,
// for tenant-wide listings (bounded), no wider than MaxTimeRange. Without
// this, an edited cursor could bypass max_time_range.
func (o Options) cursorWindow(c *domain.Cursor, bounded bool) (*domain.TimeWindow, error) {
	w, ok := c.WindowValue()
	if !ok {
		return nil, nil
	}
	if w.From.Before(minStoredTime) || w.To.After(maxStoredTime) || (bounded && w.To.Sub(w.From) > o.MaxTimeRange) {
		return nil, fmt.Errorf("%w: cursor window violates the time range policy", domain.ErrInvalidCursor)
	}
	return &w, nil
}

// cursorAsOf returns the session-status reference time frozen in c. It
// must be present and may not lie in the future.
func cursorAsOf(c *domain.Cursor, now time.Time) (time.Time, error) {
	asOf, ok := c.AsOfValue()
	if !ok || asOf.Before(minStoredTime) || asOf.After(now.Add(maxCursorClockSkew)) {
		return time.Time{}, domain.ErrInvalidCursor
	}
	return asOf, nil
}

// decodeCursor decodes an optional cursor bound to op and fingerprint.
func decodeCursor(raw, op, fingerprint string) (*domain.Cursor, error) {
	if raw == "" {
		return nil, nil
	}
	c, err := domain.DecodeCursor(raw, op, fingerprint)
	if err != nil {
		return nil, err
	}
	return &c, nil
}
