package domain

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// TimeWindow is a half-open interval [From, To).
type TimeWindow struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

// Page is the response envelope of every listing endpoint.
type Page[T any] struct {
	Data       []T         `json:"data"`
	Pagination PageInfo    `json:"pagination"`
	Window     *TimeWindow `json:"window,omitempty"`
}

// PageInfo describes how to fetch the next page.
type PageInfo struct {
	NextCursor *string `json:"next_cursor"`
	HasMore    bool    `json:"has_more"`
	Limit      int     `json:"limit"`
}

// Cursor is the decoded form of an opaque pagination cursor. It records the
// keyset position of the last returned item and binds the cursor to the
// operation, tenant and filters it was issued for (via Fingerprint) so it
// cannot be replayed against a different query or tenant.
//
// Cursors are not signed: their content is only a position inside the
// caller's own tenant-scoped result set, and every value is passed to
// ClickHouse as a typed parameter.
type Cursor struct {
	Version     int     `json:"v"`
	Operation   string  `json:"op"`
	Fingerprint string  `json:"fp"`
	Time        int64   `json:"t"`
	Key         string  `json:"k"`
	Window      []int64 `json:"w,omitempty"`
	AsOf        *int64  `json:"as,omitempty"`
}

const (
	cursorVersion   = 1
	maxCursorLength = 2048
)

// Cursor operations: one per paginated endpoint family.
const (
	OpListActors     = "actors"
	OpListSessions   = "sessions"
	OpListActivities = "activities"
)

// Position returns the keyset position stored in the cursor.
func (c Cursor) Position() Position {
	return Position{Time: time.Unix(0, c.Time).UTC(), Key: c.Key}
}

// WindowValue returns the time window frozen in the cursor, if any.
func (c Cursor) WindowValue() (TimeWindow, bool) {
	if len(c.Window) != 2 {
		return TimeWindow{}, false
	}
	return TimeWindow{From: time.Unix(0, c.Window[0]).UTC(), To: time.Unix(0, c.Window[1]).UTC()}, true
}

// AsOfValue returns the reference time frozen in the cursor, if any.
func (c Cursor) AsOfValue() (time.Time, bool) {
	if c.AsOf == nil {
		return time.Time{}, false
	}
	return time.Unix(0, *c.AsOf).UTC(), true
}

// NewCursor builds a cursor for the item at position.
func NewCursor(op, fingerprint string, position Position) Cursor {
	return Cursor{
		Version:     cursorVersion,
		Operation:   op,
		Fingerprint: fingerprint,
		Time:        position.Time.UnixNano(),
		Key:         position.Key,
	}
}

// WithWindow freezes the window of the first page into the cursor so
// later pages use the same bounds even when they were defaulted from "now".
func (c Cursor) WithWindow(w TimeWindow) Cursor {
	c.Window = []int64{w.From.UnixNano(), w.To.UnixNano()}
	return c
}

// WithAsOf freezes the reference time used to derive session status.
func (c Cursor) WithAsOf(t time.Time) Cursor {
	n := t.UnixNano()
	c.AsOf = &n
	return c
}

// Encode returns the opaque string form.
func (c Cursor) Encode() string {
	raw, err := json.Marshal(c)
	if err != nil {
		// Cursor contains only strings and integers.
		panic(fmt.Sprintf("encode cursor: %v", err))
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

// DecodeCursor parses an opaque cursor and verifies that it belongs to
// operation op and to the query identified by fingerprint.
func DecodeCursor(value, op, fingerprint string) (Cursor, error) {
	if value == "" || len(value) > maxCursorLength {
		return Cursor{}, ErrInvalidCursor
	}
	raw, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return Cursor{}, ErrInvalidCursor
	}
	var c Cursor
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&c); err != nil || decoder.More() {
		return Cursor{}, ErrInvalidCursor
	}
	if c.Version != cursorVersion || c.Operation != op || c.Fingerprint == "" {
		return Cursor{}, ErrInvalidCursor
	}
	if c.Fingerprint != fingerprint {
		// Issued for another tenant, endpoint or filter set.
		return Cursor{}, fmt.Errorf("%w: cursor does not match the request filters", ErrInvalidCursor)
	}
	if c.Key == "" || len(c.Key) > 4*MaxIdentifierLength {
		return Cursor{}, ErrInvalidCursor
	}
	if c.Window != nil {
		if len(c.Window) != 2 || c.Window[0] >= c.Window[1] {
			return Cursor{}, ErrInvalidCursor
		}
	}
	return c, nil
}

// Fingerprint identifies a query: tenant, operation and every filter that
// changes the result set. Parts are length-prefixed so that no two
// different part lists produce the same input.
func Fingerprint(tenant TenantID, op string, parts ...string) string {
	h := sha256.New()
	write := func(s string) {
		h.Write([]byte(strconv.Itoa(len(s))))
		h.Write([]byte{':'})
		h.Write([]byte(s))
	}
	write(string(tenant))
	write(op)
	for _, p := range parts {
		write(p)
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}
