package icebergstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/observa-platform/observa/libs/eventcontract"
	"github.com/observa-platform/observa/services/processing-consumer/internal/testevent"
)

func isFatal(err error) bool {
	var fatal interface{ Fatal() bool }
	return errors.As(err, &fatal) && fatal.Fatal()
}

func TestClassifyCatalogSentinels(t *testing.T) {
	cases := []struct {
		err   error
		fatal bool
	}{
		{rest.ErrUnauthorized, true},
		{rest.ErrForbidden, true},
		{catalog.ErrNoSuchTable, true},
		{catalog.ErrNoSuchNamespace, true},
		{rest.ErrServiceUnavailable, false},
		{rest.ErrServerError, false},
		{table.ErrCommitFailed, false},
		// iceberg-go reports token-endpoint network failures and rejected
		// credentials with the same sentinel, so it must stay retryable.
		{rest.ErrOAuthError, false},
		{context.DeadlineExceeded, false},
		{context.Canceled, false},
		{errors.New("connection reset by peer"), false},
	}

	for _, tc := range cases {
		t.Run(tc.err.Error(), func(t *testing.T) {
			wrapped := fmt.Errorf("load table: %w", tc.err)
			got := classifyIcebergError(wrapped)
			if isFatal(got) != tc.fatal {
				t.Fatalf("fatal = %v, want %v", isFatal(got), tc.fatal)
			}
			if !errors.Is(got, tc.err) {
				t.Fatal("classification must preserve the original error chain")
			}
		})
	}
}

// --- Polaris/REST catalog: real iceberg-go client against a fake server.

func newFakeRESTCatalog(t *testing.T, tableStatus int, errType string) *rest.Catalog {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/v1/config") {
			_, _ = io.WriteString(w, `{"defaults":{},"overrides":{}}`)
			return
		}
		w.WriteHeader(tableStatus)
		_, _ = fmt.Fprintf(w, `{"error":{"message":"rejected","type":%q,"code":%d}}`, errType, tableStatus)
	}))
	t.Cleanup(server.Close)

	cat, err := rest.NewCatalog(context.Background(), "test", server.URL, rest.WithOAuthToken("test-token"))
	if err != nil {
		t.Fatalf("rest.NewCatalog: %v", err)
	}
	t.Cleanup(func() { _ = cat.Close() })

	return cat
}

func TestWriteBatchClassifiesCatalogResponses(t *testing.T) {
	cases := []struct {
		status  int
		errType string
		fatal   bool
	}{
		{http.StatusUnauthorized, "NotAuthorizedException", true},
		{http.StatusForbidden, "ForbiddenException", true},
		{http.StatusNotFound, "NoSuchTableException", true},
		{http.StatusServiceUnavailable, "ServiceUnavailableException", false},
		{http.StatusInternalServerError, "ServerError", false},
	}

	for _, tc := range cases {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			w := &Writer{
				catalog: newFakeRESTCatalog(t, tc.status, tc.errType),
				ident:   catalog.ToIdentifier("observa", "events"),
			}

			err := w.WriteBatch(context.Background(), validItems(t, 1))
			if err == nil {
				t.Fatal("expected an error")
			}
			t.Logf("observed error: %v", err)
			if isFatal(err) != tc.fatal {
				t.Fatalf("fatal = %v, want %v: %v", isFatal(err), tc.fatal, err)
			}
			if errors.Is(err, ErrInvalidRecord) || errors.Is(err, ErrInvalidEvidenceReference) {
				t.Fatal("a catalog failure must never look like a record error")
			}
		})
	}
}

// --- Object storage: the real iceberg-go S3 FileIO (gocloud + AWS SDK v2)
// against a fake S3 endpoint, proving the structured error chain survives.

func s3ErrorServer(t *testing.T, status int, code string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(status)
		if r.Method != http.MethodHead {
			_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>test</Message><RequestId>1</RequestId></Error>`, code)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func loadS3FileIO(t *testing.T, endpoint string) iceio.WriteFileIO {
	t.Helper()
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_CONFIG_FILE", "nonexistent-config")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "nonexistent-credentials")

	fs, err := iceio.LoadFS(context.Background(), map[string]string{
		iceio.S3EndpointURL:     endpoint,
		iceio.S3Region:          "us-east-1",
		iceio.S3AccessKeyID:     "test-access-key",
		iceio.S3SecretAccessKey: "test-secret-key",
	}, "s3://warehouse/observa/events")
	if err != nil {
		t.Fatalf("LoadFS: %v", err)
	}

	writable, ok := fs.(iceio.WriteFileIO)
	if !ok {
		t.Fatalf("S3 FileIO %T is not writable", fs)
	}
	return writable
}

func TestObjectStorageErrorsAreClassifiedFromTheRealErrorChain(t *testing.T) {
	cases := []struct {
		name   string
		status int
		code   string
		fatal  bool
	}{
		{"access denied", http.StatusForbidden, "AccessDenied", true},
		{"invalid access key", http.StatusForbidden, "InvalidAccessKeyId", true},
		{"bad signature", http.StatusForbidden, "SignatureDoesNotMatch", true},
		{"missing bucket", http.StatusNotFound, "NoSuchBucket", true},
		{"expired vended token", http.StatusBadRequest, "ExpiredToken", false},
		{"throttled", http.StatusServiceUnavailable, "SlowDown", false},
		{"server error", http.StatusInternalServerError, "InternalError", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs := loadS3FileIO(t, s3ErrorServer(t, tc.status, tc.code).URL)

			err := fs.WriteFile(context.Background(), "s3://warehouse/observa/events/data/f.parquet", []byte("x"))
			if err == nil {
				t.Fatal("expected the write to fail")
			}
			t.Logf("observed error: %v", err)
			if got := classifyIcebergError(err); isFatal(got) != tc.fatal {
				t.Fatalf("fatal = %v, want %v: %v", isFatal(got), tc.fatal, err)
			}
		})
	}
}

func TestObjectStorageForbiddenWithoutBodyIsFatal(t *testing.T) {
	// Some responses (for example HEAD) carry no error document; only the
	// HTTP status identifies the failure.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()
	fs := loadS3FileIO(t, server.URL)

	_, err := fs.Open(context.Background(), "s3://warehouse/observa/events/data/f.parquet")
	if err == nil {
		t.Fatal("expected open to fail")
	}
	if !isFatal(classifyIcebergError(err)) {
		t.Fatalf("a 403 without an error body must be fatal: %v", err)
	}
	t.Logf("observed error: %v", err)
}

func TestObjectStorageMissingKeyStaysRetryable(t *testing.T) {
	fs := loadS3FileIO(t, s3ErrorServer(t, http.StatusNotFound, "NoSuchKey").URL)

	_, err := fs.Open(context.Background(), "s3://warehouse/observa/events/data/missing.parquet")
	if err == nil {
		t.Fatal("expected open to fail")
	}
	if isFatal(classifyIcebergError(err)) {
		t.Fatalf("a missing object must not be classified as a configuration failure: %v", err)
	}
	t.Logf("observed error: %v", err)
}

func TestObjectStorageUntrustedCertificateIsFatal(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	defer server.Close()

	fs := loadS3FileIO(t, server.URL)
	err := fs.WriteFile(context.Background(), "s3://warehouse/observa/events/data/f.parquet", []byte("x"))
	if err == nil {
		t.Fatal("expected certificate verification to fail")
	}
	if !isFatal(classifyIcebergError(err)) {
		t.Fatalf("certificate verification failure must be fatal: %v", err)
	}
	t.Logf("observed error: %v", err)
}

func TestObjectStorageConnectionFailureStaysRetryable(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := "http://" + listener.Addr().String()
	_ = listener.Close() // nothing listens: connection refused

	fs := loadS3FileIO(t, endpoint)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	err = fs.WriteFile(ctx, "s3://warehouse/observa/events/data/f.parquet", []byte("x"))
	if err == nil {
		t.Fatal("expected the write to fail")
	}
	if isFatal(classifyIcebergError(err)) {
		t.Fatalf("a network failure must stay retryable: %v", err)
	}
	t.Logf("observed error: %v", err)
}

func validItems(t *testing.T, offsets ...int64) []EventRecord {
	t.Helper()
	out := make([]EventRecord, 0, len(offsets))
	for _, offset := range offsets {
		record := testevent.Record(0, offset, testevent.Options{EventID: fmt.Sprintf("evt-%d", offset)})
		event, err := eventcontract.Decode(record.Value)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, EventRecord{Record: record, Event: event})
	}
	return out
}
