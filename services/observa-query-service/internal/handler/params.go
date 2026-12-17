package handler

import (
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
	"github.com/observa-platform/observa/services/observa-query-service/internal/service"
)

// Parameter names shared by several endpoints.
const (
	paramLimit             = "limit"
	paramCursor            = "cursor"
	paramOrder             = "order"
	paramFrom              = "from"
	paramTo                = "to"
	paramQuery             = "q"
	paramSort              = "sort"
	paramActorID           = "actor_id"
	paramSessionID         = "session_id"
	paramApplicationID     = "application_id"
	paramSourceApplication = "source_application"
	paramStatus            = "status"
	paramCategory          = "category"
	paramOutcome           = "outcome"
	paramEventName         = "event_name"
	paramHasSessions       = "has_sessions"
)

var (
	pageParams     = []string{paramLimit, paramCursor, paramOrder, paramFrom, paramTo}
	activityParams = []string{paramApplicationID, paramCategory, paramOutcome, paramEventName}
	sessionParams  = []string{paramSort, paramQuery, paramSourceApplication, paramStatus}
)

// query is a strict reader over the request's query string: unknown
// parameters, repeated parameters and empty values are rejected, so an
// unsupported filter is never silently ignored.
type query struct {
	values url.Values
	err    error
}

func readQuery(r *http.Request, allowed ...[]string) (*query, error) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, domain.Invalid("query", "is not a valid URL query string")
	}
	permitted := map[string]bool{}
	for _, group := range allowed {
		for _, name := range group {
			permitted[name] = true
		}
	}
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if !permitted[name] {
			return nil, domain.Invalid(name, "is not a supported parameter for this endpoint")
		}
		if len(values[name]) != 1 {
			return nil, domain.Invalid(name, "must be given at most once")
		}
		if strings.TrimSpace(values[name][0]) == "" {
			return nil, domain.Invalid(name, "must not be empty")
		}
	}
	return &query{values: values}, nil
}

func (q *query) str(name string) string { return q.values.Get(name) }

func (q *query) integer(name string) int {
	raw := q.values.Get(name)
	if raw == "" || q.err != nil {
		return 0
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		q.err = domain.Invalid(name, "must be a positive integer")
		return 0
	}
	return n
}

// timestamp parses an RFC 3339 timestamp with an explicit offset.
func (q *query) timestamp(name string) *time.Time {
	raw := q.values.Get(name)
	if raw == "" || q.err != nil {
		return nil
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		q.err = domain.Invalid(name, "must be an RFC 3339 timestamp, for example 2026-01-02T15:04:05Z")
		return nil
	}
	t = t.UTC()
	return &t
}

func (q *query) boolean(name string) *bool {
	raw := q.values.Get(name)
	if raw == "" || q.err != nil {
		return nil
	}
	var v bool
	switch raw {
	case "true":
		v = true
	case "false":
	default:
		q.err = domain.Invalid(name, "must be true or false")
		return nil
	}
	return &v
}

func (q *query) page() service.PageParams {
	return service.PageParams{
		Limit:  q.integer(paramLimit),
		Cursor: q.str(paramCursor),
		Order:  q.str(paramOrder),
	}
}

func (q *query) window() service.TimeParams {
	return service.TimeParams{From: q.timestamp(paramFrom), To: q.timestamp(paramTo)}
}

func (q *query) activityParams() service.ActivityParams {
	return service.ActivityParams{
		PageParams:    q.page(),
		TimeParams:    q.window(),
		SessionID:     q.str(paramSessionID),
		ApplicationID: q.str(paramApplicationID),
		Category:      q.str(paramCategory),
		Outcome:       q.str(paramOutcome),
		EventName:     q.str(paramEventName),
	}
}

func (q *query) sessionParams() service.SessionListParams {
	return service.SessionListParams{
		PageParams:        q.page(),
		TimeParams:        q.window(),
		Sort:              q.str(paramSort),
		Query:             q.str(paramQuery),
		ActorID:           q.str(paramActorID),
		SourceApplication: q.str(paramSourceApplication),
		Status:            q.str(paramStatus),
	}
}

// pathValue returns a required path segment.
func pathValue(r *http.Request, name string) (string, error) {
	v := r.PathValue(name)
	if v == "" {
		return "", domain.Invalid(name, fmt.Sprintf("path segment %s is required", name))
	}
	return v, nil
}
