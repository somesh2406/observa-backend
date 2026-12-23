package domain

import "time"

// ActorSummary is one actor (a distinct non-empty user_id within a tenant)
// reconstructed from events inside the listing's time window.
type ActorSummary struct {
	ActorID         string    `json:"actor_id"`
	FirstActivityAt time.Time `json:"first_activity_at"`
	LastActivityAt  time.Time `json:"last_activity_at"`
	ActivityCount   uint64    `json:"activity_count"`
	SessionCount    uint64    `json:"session_count"`
	FailureCount    uint64    `json:"failure_count"`
}

// ActorListQuery is a validated, tenant-scoped actor page request.
type ActorListQuery struct {
	Tenant        TenantID
	Window        TimeWindow
	ActorIDPrefix string
	// HasSessions, when set, keeps only actors with (true) or without
	// (false) any event carrying a session_id inside the window.
	HasSessions *bool
	Order       SortOrder
	After       *Position
	Limit       int
}

// ActorAggregate is the store's all-time aggregate for one actor.
type ActorAggregate struct {
	FirstActivityAt          time.Time
	LastActivityAt           time.Time
	SessionCount             uint64
	ActivitiesWithoutSession uint64
	Breakdown                ActivityBreakdown
	SourceApplications       []string
	LatestSessionID          string
}

// ActorDetail is the actor details response.
type ActorDetail struct {
	Actor              ActorInfo     `json:"actor"`
	ActivitySummary    ActorActivity `json:"activity_summary"`
	SessionSummary     ActorSessions `json:"session_summary"`
	MostRecentActivity *Activity     `json:"most_recent_activity"`
	// MostRecentSession is the session of the actor's latest event that
	// carries a session_id, whether or not it is still active (see its
	// status). Null when none of the actor's events has a session.
	MostRecentSession *SessionSummary `json:"most_recent_session"`
}

// ActorInfo is the identity the stored events provide for an actor. The
// event contract carries no actor type, name or profile.
type ActorInfo struct {
	ActorID            string   `json:"actor_id"`
	TenantID           TenantID `json:"tenant_id"`
	SourceApplications []string `json:"source_applications"`
}

// ActorActivity summarizes all of an actor's events.
type ActorActivity struct {
	FirstActivityAt time.Time `json:"first_activity_at"`
	LastActivityAt  time.Time `json:"last_activity_at"`
	ActivityBreakdown
}

// ActorSessions summarizes an actor's sessions.
type ActorSessions struct {
	SessionCount             uint64 `json:"session_count"`
	ActivitiesWithoutSession uint64 `json:"activities_without_session"`
}
