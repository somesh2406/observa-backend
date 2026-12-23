// Package requestid carries the per-request correlation identifier through
// contexts so that HTTP access logs and ClickHouse query logs share it.
package requestid

import (
	"context"
	"crypto/rand"
	"encoding/hex"
)

// Header is the request and response header carrying the identifier.
const Header = "X-Request-Id"

const maxLength = 128

type contextKey struct{}

// With returns a context carrying id.
func With(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, contextKey{}, id)
}

// From returns the identifier stored in ctx, or "".
func From(ctx context.Context) string {
	id, _ := ctx.Value(contextKey{}).(string)
	return id
}

// Valid reports whether a caller-supplied identifier is safe to propagate
// and log: 1-128 characters from [A-Za-z0-9._:-].
func Valid(id string) bool {
	if len(id) == 0 || len(id) > maxLength {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '.', c == '_', c == ':', c == '-':
		default:
			return false
		}
	}
	return true
}

// New generates a random 128-bit identifier.
func New() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand.Read does not fail on supported platforms.
		panic("requestid: crypto/rand failed: " + err.Error())
	}
	return hex.EncodeToString(b[:])
}
