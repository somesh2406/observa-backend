package domain

// DashboardDateLayout is the format of a daily activity bucket: a UTC
// calendar date.
const DashboardDateLayout = "2006-01-02"

// DashboardQuery is a validated, tenant-scoped dashboard request.
type DashboardQuery struct {
	Tenant TenantID
	Window TimeWindow
}

// DashboardCounts are the distinct-event counts of one aggregation scope:
// the whole window or one UTC day.
type DashboardCounts struct {
	EventCount       uint64
	UniqueActorCount uint64
	SessionCount     uint64
	FailedEventCount uint64
}

// DashboardDay is the store's aggregate for one UTC day that has events.
type DashboardDay struct {
	Date string // DashboardDateLayout
	DashboardCounts
}

// DashboardAggregate is the store's aggregate over a window. Days holds
// only the days that have events, in ascending order.
type DashboardAggregate struct {
	Totals     DashboardCounts
	Days       []DashboardDay
	Categories CategoryCounts
	Outcomes   OutcomeCounts
}

// DashboardOverview is the dashboard overview response. Every count is of
// distinct logical events (dedup_key) inside Window.
type DashboardOverview struct {
	Window            TimeWindow       `json:"window"`
	Summary           DashboardSummary `json:"summary"`
	ActivityTrend     []DailyActivity  `json:"activity_trend"`
	CategoryBreakdown CategoryCounts   `json:"category_breakdown"`
	OutcomeBreakdown  OutcomeCounts    `json:"outcome_breakdown"`
}

// DashboardSummary holds the window totals. FailureRatePercent is
// FailedEvents / TotalEvents * 100, rounded to two decimals, and 0 when
// there are no events.
type DashboardSummary struct {
	TotalEvents        uint64  `json:"total_events"`
	UniqueActors       uint64  `json:"unique_actors"`
	TotalSessions      uint64  `json:"total_sessions"`
	FailedEvents       uint64  `json:"failed_events"`
	FailureRatePercent float64 `json:"failure_rate_percent"`
}

// DailyActivity is one UTC day of the activity trend.
type DailyActivity struct {
	Date             string `json:"date"`
	EventCount       uint64 `json:"event_count"`
	UniqueActorCount uint64 `json:"unique_actor_count"`
	SessionCount     uint64 `json:"session_count"`
	FailedEventCount uint64 `json:"failed_event_count"`
}
