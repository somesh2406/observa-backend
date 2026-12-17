// Package domain holds the query service's business concepts: actors and
// sessions reconstructed from stored events, activity records, query
// parameters, pagination contracts, and domain errors. It has no HTTP or
// ClickHouse dependencies.
package domain

import (
	"errors"
	"fmt"
)

// Sentinel errors. Infrastructure layers wrap their failures with one of
// these so the HTTP layer can map them without knowing about ClickHouse.
var (
	ErrInvalidArgument = errors.New("invalid argument")
	ErrInvalidCursor   = errors.New("invalid cursor")
	ErrNotFound        = errors.New("not found")
	ErrMissingTenant   = errors.New("tenant scope missing")

	// ErrOverloaded: the instance has no free query slot.
	ErrOverloaded = errors.New("query capacity exhausted")
	// ErrTimeout: a query exceeded its deadline.
	ErrTimeout = errors.New("query timed out")
	// ErrQueryTooBroad: a query hit a per-query resource limit (memory,
	// rows read, response size). Narrower filters may succeed.
	ErrQueryTooBroad = errors.New("query exceeded resource limits")
	// ErrUnavailable: the data store is unreachable or misconfigured.
	ErrUnavailable = errors.New("data store unavailable")
)

// ValidationError describes one rejected request parameter. Its message is
// produced by this service and is safe to return to API consumers.
type ValidationError struct {
	Field  string
	Reason string
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("%s: %s", e.Field, e.Reason)
}

func (e *ValidationError) Unwrap() error { return ErrInvalidArgument }

// Invalid builds a ValidationError.
func Invalid(field, reason string) error {
	return &ValidationError{Field: field, Reason: reason}
}
