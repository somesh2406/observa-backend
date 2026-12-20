// Package handler implements the HTTP endpoints: request parsing, response
// serialization and the mapping of domain errors to HTTP status codes.
package handler

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
	"github.com/observa-platform/observa/services/observa-query-service/internal/platform/requestid"
)

// StatusClientClosedRequest is recorded (never sent) when the client
// disconnected before a response could be written.
const StatusClientClosedRequest = 499

// ErrorBody is the error response envelope.
type ErrorBody struct {
	Error ErrorDetail `json:"error"`
}

// ErrorDetail carries a stable machine-readable code and a safe message.
type ErrorDetail struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id,omitempty"`
}

// WriteJSON writes body with status.
func WriteJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// WriteError writes the error envelope.
func WriteError(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	WriteJSON(w, status, ErrorBody{Error: ErrorDetail{
		Code:      code,
		Message:   message,
		RequestID: requestid.From(r.Context()),
	}})
}

// RespondError maps err to an HTTP response. Messages never include
// ClickHouse or infrastructure details; only validation messages, which
// this service writes itself, are passed through.
func RespondError(w http.ResponseWriter, r *http.Request, logger *slog.Logger, err error) {
	var validation *domain.ValidationError
	switch {
	case errors.As(err, &validation):
		WriteError(w, r, http.StatusBadRequest, "invalid_parameter", validation.Error())
	case errors.Is(err, domain.ErrInvalidCursor):
		WriteError(w, r, http.StatusBadRequest, "invalid_cursor", "The cursor is malformed or does not belong to this request")
	case errors.Is(err, domain.ErrMissingTenant):
		WriteError(w, r, http.StatusUnauthorized, "missing_tenant_identity", "A verified tenant identity is required")
	case errors.Is(err, domain.ErrNotFound):
		WriteError(w, r, http.StatusNotFound, "not_found", "The requested resource was not found")
	case errors.Is(err, context.Canceled) && r.Context().Err() != nil:
		// The client went away; nothing can be delivered.
		w.WriteHeader(StatusClientClosedRequest)
	case errors.Is(err, domain.ErrOverloaded):
		w.Header().Set("Retry-After", "1")
		WriteError(w, r, http.StatusTooManyRequests, "too_many_requests", "The service is at query capacity; retry shortly")
	case errors.Is(err, domain.ErrTimeout):
		// 504, not 408: the client sent its request in time; the data store
		// did not answer in time. 408 also invites automatic client retries
		// of an expensive query.
		logFailure(r, logger, err)
		WriteError(w, r, http.StatusGatewayTimeout, "query_timeout", "The query did not complete in time; narrow the time range or filters")
	case errors.Is(err, domain.ErrQueryTooBroad):
		logFailure(r, logger, err)
		WriteError(w, r, http.StatusBadRequest, "query_too_broad", "The query exceeded resource limits; narrow the time range or filters")
	case errors.Is(err, domain.ErrUnavailable):
		logFailure(r, logger, err)
		WriteError(w, r, http.StatusServiceUnavailable, "dependency_unavailable", "The data store is temporarily unavailable")
	default:
		logFailure(r, logger, err)
		WriteError(w, r, http.StatusInternalServerError, "internal_error", "The request could not be processed")
	}
}

func logFailure(r *http.Request, logger *slog.Logger, err error) {
	if logger == nil {
		return
	}
	logger.LogAttrs(r.Context(), slog.LevelWarn, "request failed",
		slog.String("request_id", requestid.From(r.Context())),
		slog.String("route", r.Pattern),
		slog.String("error", err.Error()),
	)
}
