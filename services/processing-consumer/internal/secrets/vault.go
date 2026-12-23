package secrets

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	vaultapi "github.com/hashicorp/vault/api"
)

const defaultKVV2Mount = "secret"

type VaultClient struct {
	client *vaultapi.Client
	mount  string
}

// NewVault constructs an authenticated Vault API client.
func NewVault(
	address string,
	token string,
	skipTLSVerify bool,
) (*VaultClient, error) {
	address = strings.TrimSpace(address)
	token = strings.TrimSpace(token)

	if address == "" {
		return nil, errors.New("Vault address is required")
	}

	if token == "" {
		return nil, errors.New("Vault token is required")
	}

	parsedURL, err := url.Parse(address)
	if err != nil {
		return nil, fmt.Errorf("parse Vault address: %w", err)
	}

	if (parsedURL.Scheme != "http" && parsedURL.Scheme != "https") ||
		parsedURL.Host == "" {
		return nil, errors.New("Vault address must be an absolute HTTP or HTTPS URL")
	}

	// DefaultConfig reads VAULT_* environment variables. That includes
	// VAULT_SKIP_VERIFY, which would disable certificate verification and
	// bypass the validated, development-only vault.skip_tls_verify setting.
	cfg := vaultapi.DefaultConfig()
	cfg.Address = address

	base := cfg.HttpClient.Transport
	if base == nil {
		base = http.DefaultTransport
	}

	transport, ok := base.(*http.Transport)
	if !ok {
		return nil, errors.New(
			"Vault HTTP transport does not support TLS customization",
		)
	}

	transport = transport.Clone()

	// Clone the configuration DefaultConfig produced, keeping any CA or
	// client-certificate settings it loaded (for example VAULT_CACERT).
	tlsConfig := transport.TLSClientConfig
	if tlsConfig == nil {
		tlsConfig = &tls.Config{}
	} else {
		tlsConfig = tlsConfig.Clone()
	}

	tlsConfig.MinVersion = tls.VersionTLS12

	// The validated configuration is authoritative for certificate
	// verification, whatever the environment says.
	tlsConfig.InsecureSkipVerify = skipTLSVerify // #nosec G402 -- true is permitted only in development

	transport.TLSClientConfig = tlsConfig
	cfg.HttpClient.Transport = transport

	client, err := vaultapi.NewClient(cfg)
	if err != nil {
		return nil, fmt.Errorf("initialize Vault API client: %w", err)
	}

	client.SetToken(token)

	return &VaultClient{
		client: client,
		mount:  defaultKVV2Mount,
	}, nil
}

// FetchKafkaCredentials retrieves Kafka SASL credentials from Vault KV v2.
func (v *VaultClient) FetchKafkaCredentials(
	ctx context.Context,
	path string,
	userKey string,
	passKey string,
) (string, string, error) {
	if v == nil || v.client == nil {
		return "", "", errors.New("Vault client is not initialized")
	}

	if ctx == nil {
		return "", "", errors.New("Vault request context is nil")
	}

	path = strings.Trim(strings.TrimSpace(path), "/")

	if path == "" ||
		strings.HasPrefix(path, "data/") ||
		strings.HasPrefix(path, "secret/") {
		return "", "", errors.New(
			"Vault path must be relative to the secret KV v2 mount",
		)
	}

	if strings.TrimSpace(userKey) == "" {
		return "", "", errors.New("Vault Kafka username secret key is required")
	}

	if strings.TrimSpace(passKey) == "" {
		return "", "", errors.New("Vault Kafka password secret key is required")
	}

	if userKey == passKey {
		return "", "", errors.New(
			"Vault Kafka username and password secret keys must be different",
		)
	}

	secret, err := v.client.KVv2(v.mount).Get(ctx, path)
	if err != nil {
		return "", "", fmt.Errorf(
			"read Vault KV v2 secret %q: %w",
			path,
			err,
		)
	}

	if secret == nil || secret.Data == nil {
		return "", "", errors.New("Vault secret contains no data")
	}

	username, ok := secret.Data[userKey].(string)
	if !ok || strings.TrimSpace(username) == "" {
		return "", "", fmt.Errorf(
			"Vault secret %q has no valid username field %q",
			path,
			userKey,
		)
	}

	password, ok := secret.Data[passKey].(string)
	if !ok || strings.TrimSpace(password) == "" {
		return "", "", fmt.Errorf(
			"Vault secret %q has no valid password field %q",
			path,
			passKey,
		)
	}

	return username, password, nil
}
