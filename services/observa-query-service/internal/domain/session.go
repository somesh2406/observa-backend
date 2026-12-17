package domain

import "time"

// SessionStatus is derived from the latest event time; the contract has no
// session-end event, so "completed" cannot be observed.
type SessionStatus string

const (
	// SessionActive: the latest event is newer than the inactivity timeout.
	SessionActive SessionStatus = "active"
	// SessionInactive: no event within the inactivity timeout.
	SessionInactive SessionStatus = "inactive"
)

// ParseSessionStatus validates a status filter value.
func ParseSessionStatus(value string) (SessionStatus, bool) {
	switch SessionStatus(value) {
	case SessionActive, SessionInactive:
		return SessionStatus(value), true
	}
	return "", false
}

// StatusAt derives the status of a session whose latest event is
// lastActivity, as observed at asOf.
func StatusAt(lastActivity, asOf time.Time, inactivity time.Duration) SessionStatus {
	if lastActivity.After(asOf.Add(-inactivity)) {
		return SessionActive
	}
	return SessionInactive
}

// MaxListedValues bounds the per-session and per-actor value lists
// (source applications, application ids) returned in summaries.
const MaxListedValues = 10

// Derive sets the values computed from the stored time boundaries.
func (s *SessionSummary) Derive(asOf time.Time, inactivity time.Duration) {
	s.DurationMS = s.LastActivityAt.Sub(s.StartedAt).Milliseconds()
	s.Status = StatusAt(s.LastActivityAt, asOf, inactivity)
}

// SessionSummary is one session reconstructed from the events that carry
// its session_id. Counts are distinct events (duplicates removed).
type SessionSummary struct {
	SessionID string `json:"session_id"`
	// ActorID is the user_id of the latest event in the session that has
	// one; null when no event in the session identifies an actor.
	ActorID    *string `json:"actor_id"`
	ActorCount uint64  `json:"actor_count"`
	// SourceApplications and ApplicationIDs hold up to MaxListedValues
	// distinct values, sorted.
	SourceApplications []string      `json:"source_applications"`
	ApplicationIDs     []string      `json:"application_ids"`
	StartedAt          time.Time     `json:"started_at"`
	LastActivityAt     time.Time     `json:"last_activity_at"`
	DurationMS         int64         `json:"duration_ms"`
	Status             SessionStatus `json:"status"`
	ActivityCount      uint64        `json:"activity_count"`
	FailureCount       uint64        `json:"failure_count"`
}

// SessionSort selects the session ordering column.
type SessionSort string

const (
	SessionSortStartedAt      SessionSort = "started_at"
	SessionSortLastActivityAt SessionSort = "last_activity_at"
)

// SessionListQuery is a validated, tenant-scoped session page request.
type SessionListQuery struct {
	Tenant TenantID
	// Window, when set, restricts the events aggregated into each summary.
	Window            *TimeWindow
	ActorID           string
	SessionIDPrefix   string
	SourceApplication string
	Status            SessionStatus
	// ActiveSince is the threshold for Status: sessions whose latest event
	// is after it are active.
	ActiveSince time.Time
	Sort        SessionSort
	Order       SortOrder
	After       *Position
	Limit       int
}

// OutcomeCounts counts distinct events per outcome.
type OutcomeCounts struct {
	Succeeded   uint64 `json:"succeeded"`
	Failed      uint64 `json:"failed"`
	Denied      uint64 `json:"denied"`
	Cancelled   uint64 `json:"cancelled"`
	Unknown     uint64 `json:"unknown"`
	Unspecified uint64 `json:"unspecified"`
}

// CategoryCounts counts distinct events per contract category.
type CategoryCounts struct {
	UserAction      uint64 `json:"user_action"`
	BusinessState   uint64 `json:"business_state"`
	TechnicalSignal uint64 `json:"technical_signal"`
}

// ActivityBreakdown is the bounded activity summary of an actor or session.
// FailureCount equals OutcomeCounts.Failed: an event is a failure only when
// its producer reported outcome "failed".
type ActivityBreakdown struct {
	ActivityCount  uint64         `json:"activity_count"`
	FailureCount   uint64         `json:"failure_count"`
	OutcomeCounts  OutcomeCounts  `json:"outcome_counts"`
	CategoryCounts CategoryCounts `json:"category_counts"`
	DistinctEvents uint64         `json:"distinct_event_names"`
}

// SessionAggregate is the store's whole-session aggregate.
type SessionAggregate struct {
	Summary   SessionSummary
	Breakdown ActivityBreakdown
	SourceIDs []string
}

// SessionDetail is the session details response.
type SessionDetail struct {
	Session         SessionInfo       `json:"session"`
	TimeBoundaries  TimeBoundaries    `json:"time_boundaries"`
	ActivitySummary ActivityBreakdown `json:"activity_summary"`
}

// SessionInfo identifies a session and its context.
type SessionInfo struct {
	SessionID          string        `json:"session_id"`
	TenantID           TenantID      `json:"tenant_id"`
	ActorID            *string       `json:"actor_id"`
	ActorCount         uint64        `json:"actor_count"`
	SourceApplications []string      `json:"source_applications"`
	SourceIDs          []string      `json:"source_ids"`
	ApplicationIDs     []string      `json:"application_ids"`
	Status             SessionStatus `json:"status"`
}

// TimeBoundaries are the first and last event times of a session.
type TimeBoundaries struct {
	StartedAt      time.Time `json:"started_at"`
	LastActivityAt time.Time `json:"last_activity_at"`
	DurationMS     int64     `json:"duration_ms"`
}
