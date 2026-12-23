package domain

import (
	"context"
	"unicode"
	"unicode/utf8"
)

// MaxIdentifierLength mirrors the event contract limit for context
// identifiers (user_id, session_id, business_application_id).
const MaxIdentifierLength = 128

// TenantID is the authorized tenant scope of a request. It is obtained
// only from trusted identity propagation, never from query parameters.
type TenantID string

type tenantKey struct{}

// WithTenant stores the authorized tenant in ctx.
func WithTenant(ctx context.Context, tenant TenantID) context.Context {
	return context.WithValue(ctx, tenantKey{}, tenant)
}

// TenantFrom returns the authorized tenant, or ErrMissingTenant.
func TenantFrom(ctx context.Context) (TenantID, error) {
	tenant, ok := ctx.Value(tenantKey{}).(TenantID)
	if !ok || tenant == "" {
		return "", ErrMissingTenant
	}
	return tenant, nil
}

// ValidContextIdentifier reports whether value can be a stored event-context
// identifier (user_id, session_id, business_application_id). It applies the
// event contract's rule exactly: 1-128 characters. The contract allows
// surrounding whitespace and control characters, so lookups must accept
// them too; otherwise an actor or session returned by a listing could not
// be opened. Values are bound as typed, escaped query parameters.
func ValidContextIdentifier(value string) bool {
	return value != "" && utf8.ValidString(value) && utf8.RuneCountInString(value) <= MaxIdentifierLength
}

// ValidIdentifier reports whether value is a plausible tenant identifier:
// 1-128 characters with no control characters and no surrounding
// whitespace. Values that cannot exist in storage are rejected up front.
func ValidIdentifier(value string) bool {
	if value == "" || !utf8.ValidString(value) || utf8.RuneCountInString(value) > MaxIdentifierLength {
		return false
	}
	first, _ := utf8.DecodeRuneInString(value)
	last, _ := utf8.DecodeLastRuneInString(value)
	if unicode.IsSpace(first) || unicode.IsSpace(last) {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}
