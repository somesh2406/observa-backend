package secrets

import (
	"context"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// vaultServer serves a KV v2 secret over TLS with a self-signed certificate.
func vaultServer(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Vault-Token") != "test-token" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"errors":["permission denied"]}`)
			return
		}
		if r.URL.Path != "/v1/secret/data/kafka/processing" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"data":{"data":{"username":"processing","password":"p@ss"},"metadata":{"version":1}}}`)
	}))
	t.Cleanup(server.Close)
	return server
}

func fetch(t *testing.T, address, token string, skipVerify bool) (string, string, error) {
	t.Helper()
	client, err := NewVault(address, token, skipVerify)
	if err != nil {
		t.Fatalf("NewVault: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return client.FetchKafkaCredentials(ctx, "kafka/processing", "username", "password")
}

func clearVaultEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{"VAULT_SKIP_VERIFY", "VAULT_CACERT", "VAULT_CAPATH", "VAULT_TOKEN", "VAULT_ADDR", "VAULT_NAMESPACE", "VAULT_MAX_RETRIES"} {
		t.Setenv(name, "")
	}
	t.Setenv("VAULT_MAX_RETRIES", "0")
}

// Regression test for M3: VAULT_SKIP_VERIFY read by the Vault library must not
// disable certificate verification when the validated configuration keeps it on.
func TestEnvironmentCannotDisableCertificateVerification(t *testing.T) {
	clearVaultEnv(t)
	server := vaultServer(t)
	t.Setenv("VAULT_SKIP_VERIFY", "true")

	_, _, err := fetch(t, server.URL, "test-token", false)
	if err == nil {
		t.Fatal("an untrusted certificate was accepted because of VAULT_SKIP_VERIFY")
	}
	if !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("expected a certificate verification error, got %v", err)
	}
}

func TestConfiguredSkipVerifyIsHonoured(t *testing.T) {
	clearVaultEnv(t)
	server := vaultServer(t)

	username, password, err := fetch(t, server.URL, "test-token", true)
	if err != nil {
		t.Fatalf("development skip-verify configuration rejected: %v", err)
	}
	if username != "processing" || password != "p@ss" {
		t.Fatalf("credentials = %q/%q", username, password)
	}
}

// A custom CA supplied through VAULT_CACERT must keep working: verification
// stays on and succeeds against the trusted certificate.
func TestCustomCAFromEnvironmentIsPreserved(t *testing.T) {
	clearVaultEnv(t)
	server := vaultServer(t)

	caFile := filepath.Join(t.TempDir(), "ca.pem")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := os.WriteFile(caFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VAULT_CACERT", caFile)

	if _, _, err := fetch(t, server.URL, "test-token", false); err != nil {
		t.Fatalf("trusted custom CA rejected: %v", err)
	}
}

func TestInvalidVaultTokenFailsWithoutLeakingIt(t *testing.T) {
	clearVaultEnv(t)
	server := vaultServer(t)

	_, _, err := fetch(t, server.URL, "wrong-token-value", true)
	if err == nil {
		t.Fatal("an invalid token was accepted")
	}
	if strings.Contains(err.Error(), "wrong-token-value") {
		t.Fatal("the Vault token leaked into the error")
	}
}

func TestVaultPathMustBeRelativeToMount(t *testing.T) {
	client, err := NewVault("https://vault.example", "token", false)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"", "secret/kafka", "data/kafka"} {
		if _, _, err := client.FetchKafkaCredentials(context.Background(), path, "u", "p"); err == nil {
			t.Fatalf("path %q accepted", path)
		}
	}
}
