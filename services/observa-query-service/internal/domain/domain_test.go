package domain

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestCursorRoundTrip(t *testing.T) {
	fp := Fingerprint("tenant-a", OpListActivities, "actor-1", "asc")
	at := time.Date(2026, 12, 17, 10, 53, 49, 238_000_001, time.UTC)
	window := TimeWindow{From: at.Add(-time.Hour), To: at}

	encoded := NewCursor(OpListActivities, fp, Position{Time: at, Key: strings.Repeat("a", 64)}).
		WithWindow(window).WithAsOf(at).Encode()

	decoded, err := DecodeCursor(encoded, OpListActivities, fp)
	if err != nil {
		t.Fatalf("DecodeCursor: %v", err)
	}
	if p := decoded.Position(); !p.Time.Equal(at) || p.Key != strings.Repeat("a", 64) {
		t.Errorf("position = %+v, nanosecond precision must be preserved", p)
	}
	if w, ok := decoded.WindowValue(); !ok || !w.From.Equal(window.From) || !w.To.Equal(window.To) {
		t.Errorf("window = %+v %v", w, ok)
	}
	if asOf, ok := decoded.AsOfValue(); !ok || !asOf.Equal(at) {
		t.Errorf("as_of = %v %v", asOf, ok)
	}
	if strings.ContainsAny(encoded, "+/=") {
		t.Errorf("cursor must be URL-safe: %q", encoded)
	}
}

func TestCursorRejectsMismatchesAndTampering(t *testing.T) {
	fp := Fingerprint("tenant-a", OpListSessions, "x")
	valid := NewCursor(OpListSessions, fp, Position{Time: time.Unix(10, 0), Key: "s1"}).Encode()
	encode := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }

	cases := map[string]struct {
		value, op, fp string
	}{
		"empty":               {"", OpListSessions, fp},
		"not base64":          {"%%%", OpListSessions, fp},
		"not json":            {encode("nope"), OpListSessions, fp},
		"unknown field":       {encode(`{"v":1,"op":"sessions","fp":"` + fp + `","t":1,"k":"s","x":1}`), OpListSessions, fp},
		"wrong version":       {encode(`{"v":2,"op":"sessions","fp":"` + fp + `","t":1,"k":"s"}`), OpListSessions, fp},
		"empty key":           {encode(`{"v":1,"op":"sessions","fp":"` + fp + `","t":1,"k":""}`), OpListSessions, fp},
		"bad window":          {encode(`{"v":1,"op":"sessions","fp":"` + fp + `","t":1,"k":"s","w":[5,1]}`), OpListSessions, fp},
		"other operation":     {valid, OpListActors, fp},
		"other fingerprint":   {valid, OpListSessions, Fingerprint("tenant-b", OpListSessions, "x")},
		"oversized":           {strings.Repeat("a", 4096), OpListSessions, fp},
		"trailing json value": {encode(`{"v":1,"op":"sessions","fp":"` + fp + `","t":1,"k":"s"}{}`), OpListSessions, fp},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := DecodeCursor(tc.value, tc.op, tc.fp); !errors.Is(err, ErrInvalidCursor) {
				t.Fatalf("err = %v, want ErrInvalidCursor", err)
			}
		})
	}
}

func TestFingerprintSeparatesTenantsAndParts(t *testing.T) {
	base := Fingerprint("tenant-a", OpListActors, "ab", "c")
	for name, other := range map[string]string{
		"tenant":   Fingerprint("tenant-b", OpListActors, "ab", "c"),
		"op":       Fingerprint("tenant-a", OpListSessions, "ab", "c"),
		"boundary": Fingerprint("tenant-a", OpListActors, "a", "bc"),
		"value":    Fingerprint("tenant-a", OpListActors, "ab", "d"),
	} {
		if other == base {
			t.Errorf("%s change must change the fingerprint", name)
		}
	}
	if Fingerprint("tenant-a", OpListActors, "ab", "c") != base {
		t.Error("fingerprint must be deterministic")
	}
}

func TestTenantContext(t *testing.T) {
	if _, err := TenantFrom(context.Background()); !errors.Is(err, ErrMissingTenant) {
		t.Fatalf("missing tenant: err = %v", err)
	}
	if _, err := TenantFrom(WithTenant(context.Background(), "")); !errors.Is(err, ErrMissingTenant) {
		t.Fatalf("empty tenant: err = %v", err)
	}
	got, err := TenantFrom(WithTenant(context.Background(), "tenant-a"))
	if err != nil || got != "tenant-a" {
		t.Fatalf("got %q %v", got, err)
	}
}

func TestValidIdentifier(t *testing.T) {
	for _, ok := range []string{"usr_1", "9aeaf29e-76d3-4fa6-b9cc-28541d2380a5", "a/b c", strings.Repeat("é", 128)} {
		if !ValidIdentifier(ok) {
			t.Errorf("%q should be valid", ok)
		}
	}
	for _, bad := range []string{"", " lead", "trail ", "nul\x00", "line\nbreak", strings.Repeat("x", 129), "\xff"} {
		if ValidIdentifier(bad) {
			t.Errorf("%q should be invalid", bad)
		}
	}
}

func TestCategoryAndOutcomeMapping(t *testing.T) {
	for _, c := range Categories {
		got, ok := CategoryForEventType(c.EventType())
		if !ok || got != c {
			t.Errorf("round trip failed for %s", c)
		}
	}
	if got := CategoryUserAction.EventType(); got != "com.observa.user_action" {
		t.Errorf("event type = %s", got)
	}
	if _, ok := CategoryForEventType("com.example.other"); ok {
		t.Error("unknown types must not map to a category")
	}
	if _, ok := ParseCategory("navigation"); ok {
		t.Error("categories outside the contract must be rejected")
	}
	if _, ok := ParseOutcome("error"); ok {
		t.Error("outcomes outside the contract must be rejected")
	}
	if o, ok := ParseOutcome("denied"); !ok || o != OutcomeDenied {
		t.Error("contract outcome must parse")
	}
	if !ValidEventName("loan.submit") || ValidEventName("Loan Submit") {
		t.Error("event name validation does not follow the contract")
	}
}

func TestSessionStatusDerivation(t *testing.T) {
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	s := SessionSummary{StartedAt: now.Add(-50 * time.Minute), LastActivityAt: now.Add(-29 * time.Minute)}
	s.Derive(now, 30*time.Minute)
	if s.Status != SessionActive || s.DurationMS != 21*60*1000 {
		t.Errorf("got %s %d", s.Status, s.DurationMS)
	}
	if StatusAt(now.Add(-30*time.Minute), now, 30*time.Minute) != SessionInactive {
		t.Error("exactly at the timeout the session is inactive")
	}
}

func TestValidationErrorWrapsInvalidArgument(t *testing.T) {
	err := Invalid("limit", "too large")
	if !errors.Is(err, ErrInvalidArgument) || err.Error() != "limit: too large" {
		t.Fatalf("err = %v", err)
	}
}

func TestValidContextIdentifierFollowsTheContract(t *testing.T) {
	for _, ok := range []string{"u1", " padded ", `CORP\tsmith`, "tab\there", "a/b", strings.Repeat("é", 128)} {
		if !ValidContextIdentifier(ok) {
			t.Errorf("%q is a legal context identifier", ok)
		}
	}
	for _, bad := range []string{"", strings.Repeat("x", 129), "\xff"} {
		if ValidContextIdentifier(bad) {
			t.Errorf("%q must be rejected", bad)
		}
	}
}

func TestDeriveUsesLatestEventForStatus(t *testing.T) {
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	s := SessionSummary{StartedAt: now.Add(-3 * time.Hour), LastActivityAt: now.Add(-2 * time.Hour), LatestEventAt: now.Add(-time.Minute)}
	s.Derive(now, 30*time.Minute)
	if s.Status != SessionActive || s.DurationMS != int64(time.Hour/time.Millisecond) {
		t.Errorf("got %s %d: status follows the latest event, duration the summarized events", s.Status, s.DurationMS)
	}
	idle := SessionSummary{StartedAt: now.Add(-3 * time.Hour), LastActivityAt: now.Add(-2 * time.Hour)}
	idle.Derive(now, 30*time.Minute)
	if idle.Status != SessionInactive {
		t.Errorf("without LatestEventAt the last activity decides: %s", idle.Status)
	}
}
