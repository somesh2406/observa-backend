package evidence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestPutPersistsExactBytesAndReturnsDigestAndObjectKey(t *testing.T) {
	body := []byte("{ \"specversion\": \"1.0\" }\n")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Fatalf("method=%s", r.Method)
		}
		if r.URL.Path != "/raw-evidence/v1/e9da86d351cf9a7642d8c50195c3f466220911a15c177809bd1161a51e8c5f24/56a8547b7d0728427b4d8407ebd93f869c05b234099f10e73a55f2390868d39c/2026/11/16/04642363b830cd2cff53888faf05566f2fe34a0092f8a06450f23fe1b2757a1b.json" {
			t.Fatalf("unexpected object path: %s", r.URL.Path)
		}
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=access/") {
			t.Fatalf("missing SigV4 authorization")
		}
		if r.Header.Get("x-amz-content-sha256") == "" || r.Header.Get("x-amz-date") == "" {
			t.Fatal("missing signed AWS headers")
		}
		got, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(body) {
			t.Fatalf("body changed: %q", got)
		}
		w.Header().Set("x-amz-version-id", "version-123")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	store, err := NewS3(Options{Endpoint: server.URL, Region: "us-east-1", Bucket: "raw-evidence", AccessKey: "access", SecretKey: "secret", Now: func() time.Time { return time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC) }})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := store.Put(context.Background(), "tenant", "test/1/source", "ingestion", body)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(body)
	if ref.Bucket != "raw-evidence" || ref.VersionID != "version-123" || ref.Size != int64(len(body)) || ref.SHA256 != hex.EncodeToString(digest[:]) {
		t.Fatalf("invalid evidence reference: %+v", ref)
	}
}

func TestPutReturnsObjectStoreError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "denied", http.StatusForbidden) }))
	defer server.Close()
	store, err := NewS3(Options{Endpoint: server.URL, Region: "us-east-1", Bucket: "raw", AccessKey: "a", SecretKey: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(context.Background(), "t", "s", "i", []byte("payload")); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected S3 403 error, got %v", err)
	}
}

func TestNewS3RejectsInvalidConfiguration(t *testing.T) {
	if _, err := NewS3(Options{Endpoint: "localhost:9000", Region: "us-east-1", Bucket: "raw", AccessKey: "a", SecretKey: "s"}); err == nil {
		t.Fatal("expected invalid endpoint error")
	}
}

func TestPutFailsClosedWhenVersionIDIsMissing(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer server.Close()
	store, err := NewS3(Options{Endpoint: server.URL, Region: "us-east-1", Bucket: "raw", AccessKey: "a", SecretKey: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(context.Background(), "t", "s", "i", []byte("payload")); err == nil || !strings.Contains(err.Error(), "version ID") {
		t.Fatalf("expected missing object version to fail closed, got %v", err)
	}
}

func TestNewS3RejectsEndpointCredentialsAndQuery(t *testing.T) {
	for _, endpoint := range []string{"http://user:pass@localhost:9000", "http://localhost:9000?token=secret"} {
		if _, err := NewS3(Options{Endpoint: endpoint, Region: "us-east-1", Bucket: "raw", AccessKey: "a", SecretKey: "s"}); err == nil {
			t.Fatalf("expected endpoint %q to be rejected", endpoint)
		}
	}
}

func TestReadyRequiresVersioningAndDefaultComplianceRetention(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead && r.URL.RawQuery == "":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.RawQuery == "object-lock=":
			_, _ = io.WriteString(w, `<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>30</Days></DefaultRetention></Rule></ObjectLockConfiguration>`)
		case r.Method == http.MethodGet && r.URL.RawQuery == "versioning=":
			_, _ = io.WriteString(w, `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)
		default:
			t.Errorf("unexpected readiness request: %s %s", r.Method, r.URL.String())
			http.Error(w, "unexpected request", http.StatusBadRequest)
		}
	}))
	defer server.Close()
	store, err := NewS3(Options{Endpoint: server.URL, Region: "us-east-1", Bucket: "raw", AccessKey: "a", SecretKey: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Ready(context.Background()); err != nil {
		t.Fatalf("Ready: %v", err)
	}
}

func TestReadyRejectsGovernanceOrMissingRetention(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.RawQuery {
		case "":
			w.WriteHeader(http.StatusOK)
		case "object-lock=":
			_, _ = io.WriteString(w, `<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>30</Days></DefaultRetention></Rule></ObjectLockConfiguration>`)
		case "versioning=":
			_, _ = io.WriteString(w, `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)
		}
	}))
	defer server.Close()
	store, err := NewS3(Options{Endpoint: server.URL, Region: "us-east-1", Bucket: "raw", AccessKey: "a", SecretKey: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Ready(context.Background()); err == nil || !strings.Contains(err.Error(), "COMPLIANCE") {
		t.Fatalf("expected COMPLIANCE retention error, got %v", err)
	}
}
