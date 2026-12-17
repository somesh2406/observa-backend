package domain

import (
	"encoding/json"
	"regexp"
	"time"
)

// Category is the event category defined by the event contract's closed
// CloudEvents type enum. It is not inferred from event names.
type Category string

const (
	CategoryUserAction      Category = "user_action"
	CategoryBusinessState   Category = "business_state"
	CategoryTechnicalSignal Category = "technical_signal"
)

// Categories lists every category in a stable order.
var Categories = []Category{CategoryUserAction, CategoryBusinessState, CategoryTechnicalSignal}

// EventType returns the stored CloudEvents type for the category.
func (c Category) EventType() string { return "com.observa." + string(c) }

// ParseCategory validates a category name.
func ParseCategory(value string) (Category, bool) {
	for _, c := range Categories {
		if string(c) == value {
			return c, true
		}
	}
	return "", false
}

// CategoryForEventType maps a stored CloudEvents type to its category.
func CategoryForEventType(eventType string) (Category, bool) {
	for _, c := range Categories {
		if c.EventType() == eventType {
			return c, true
		}
	}
	return "", false
}

// Outcome is the contract's closed outcome enum. Events without an outcome
// are stored with an empty string and reported as null / "unspecified".
type Outcome string

const (
	OutcomeSucceeded Outcome = "succeeded"
	OutcomeFailed    Outcome = "failed"
	OutcomeDenied    Outcome = "denied"
	OutcomeCancelled Outcome = "cancelled"
	OutcomeUnknown   Outcome = "unknown"
)

var outcomes = []Outcome{OutcomeSucceeded, OutcomeFailed, OutcomeDenied, OutcomeCancelled, OutcomeUnknown}

// ParseOutcome validates an outcome value.
func ParseOutcome(value string) (Outcome, bool) {
	for _, o := range outcomes {
		if string(o) == value {
			return o, true
		}
	}
	return "", false
}

var eventNamePattern = regexp.MustCompile(`^[a-z][a-z0-9]*(?:[._:-][a-z0-9]+)*$`)

// ValidEventName applies the event contract's event_name rule.
func ValidEventName(value string) bool {
	return len(value) <= 128 && eventNamePattern.MatchString(value)
}

// Activity is one stored event, presented as a step of an actor or session
// journey. Optional contract fields are null when the producer omitted them.
//
// Screen, page, navigation, channel, platform and similar details are not
// part of the event contract; producers may send them inside Attributes,
// which is returned verbatim.
type Activity struct {
	EventID           string          `json:"event_id"`
	EventType         string          `json:"event_type"`
	Category          *Category       `json:"category"`
	EventName         string          `json:"event_name"`
	Outcome           *string         `json:"outcome"`
	Subject           *string         `json:"subject"`
	OccurredAt        time.Time       `json:"occurred_at"`
	ReceivedAt        time.Time       `json:"received_at"`
	ActorID           *string         `json:"actor_id"`
	SessionID         *string         `json:"session_id"`
	ApplicationID     *string         `json:"application_id"`
	SourceApplication string          `json:"source_application"`
	SourceID          string          `json:"source_id"`
	RequestID         *string         `json:"request_id"`
	TraceID           *string         `json:"trace_id"`
	SpanID            *string         `json:"span_id"`
	ProducerVersion   *string         `json:"producer_version"`
	Error             *ActivityError  `json:"error"`
	Attributes        json.RawMessage `json:"attributes"`

	// Position is the keyset position of the record; it is encoded into
	// cursors and never serialized directly.
	Position Position `json:"-"`
}

// ActivityError is the event's data.error object.
type ActivityError struct {
	Code     *string `json:"code"`
	Category *string `json:"category"`
	Message  *string `json:"message"`
}

// SortOrder is the direction of a keyset-ordered listing.
type SortOrder string

const (
	Ascending  SortOrder = "asc"
	Descending SortOrder = "desc"
)

// Position is a keyset position: a timestamp plus a unique tie-breaker.
type Position struct {
	Time time.Time
	Key  string
}

// ActivityFilter selects events. Exactly one of ActorID or SessionID scopes
// the query; the other fields narrow it.
type ActivityFilter struct {
	ActorID       string
	SessionID     string
	ApplicationID string
	Category      Category
	Outcome       Outcome
	EventName     string
	From          *time.Time // inclusive
	To            *time.Time // exclusive
}

// ActivityQuery is a validated, tenant-scoped activity page request.
type ActivityQuery struct {
	Tenant TenantID
	Filter ActivityFilter
	Order  SortOrder
	After  *Position
	Limit  int
}
