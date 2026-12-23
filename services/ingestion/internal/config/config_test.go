package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/viper"
)

// writeConfig creates an isolated configuration file for a test.
func writeConfig(t *testing.T, content string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "config.json")

	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	return path
}

// isolateConfigEnvironment prevents machine-level OBSERVA variables
// from unexpectedly influencing configuration tests.
func isolateConfigEnvironment(t *testing.T) {
	t.Helper()

	keys := []string{
		"OBSERVA_SERVICE",
		"OBSERVA_ENVIRONMENT",

		"OBSERVA_HTTP_ADDRESS",
		"OBSERVA_HTTP_READ_HEADER_TIMEOUT",
		"OBSERVA_HTTP_READ_TIMEOUT",
		"OBSERVA_HTTP_WRITE_TIMEOUT",
		"OBSERVA_HTTP_IDLE_TIMEOUT",
		"OBSERVA_HTTP_SHUTDOWN_TIMEOUT",
		"OBSERVA_HTTP_PUBLISH_TIMEOUT",
		"OBSERVA_HTTP_MAX_BODY_BYTES",

		"OBSERVA_DEVELOPMENT_ALLOW_UNAUTHENTICATED",
		"OBSERVA_DEVELOPMENT_ALLOW_NON_LOOPBACK_BIND",
		"OBSERVA_DEVELOPMENT_TENANT_ID",
		"OBSERVA_DEVELOPMENT_SOURCE_ID",

		"OBSERVA_KAFKA_BROKERS",
		"OBSERVA_KAFKA_TOPIC",
		"OBSERVA_KAFKA_DELIVERY_TIMEOUT",
		"OBSERVA_KAFKA_SASL_MECHANISM",
		"OBSERVA_KAFKA_TLS",
		"OBSERVA_KAFKA_USERNAME_SECRET_KEY",
		"OBSERVA_KAFKA_PASSWORD_SECRET_KEY",

		"OBSERVA_VAULT_ENABLED",
		"OBSERVA_VAULT_ADDRESS",
		"OBSERVA_VAULT_KV_V2_PATH",
		"OBSERVA_VAULT_TOKEN_ENV",
		"OBSERVA_VAULT_REQUEST_TIMEOUT",
		"OBSERVA_VAULT_SKIP_TLS_VERIFY",

		"OBSERVA_TENANT_RATE_LIMIT_REQUESTS",
		"OBSERVA_TENANT_RATE_LIMIT_WINDOW",
		"OBSERVA_TENANT_RATE_LIMIT_REDIS_ADDRESS",
		"OBSERVA_TENANT_RATE_LIMIT_REDIS_USERNAME_ENV",
		"OBSERVA_TENANT_RATE_LIMIT_REDIS_PASSWORD_ENV",
		"OBSERVA_TENANT_RATE_LIMIT_REDIS_DB",
		"OBSERVA_TENANT_RATE_LIMIT_REDIS_TLS",
		"OBSERVA_TENANT_RATE_LIMIT_DIAL_TIMEOUT",

		"OBSERVA_EVIDENCE_STORAGE_ENABLED",
		"OBSERVA_EVIDENCE_STORAGE_ENDPOINT",
		"OBSERVA_EVIDENCE_STORAGE_REGION",
		"OBSERVA_EVIDENCE_STORAGE_BUCKET",
		"OBSERVA_EVIDENCE_STORAGE_ACCESS_KEY_ENV",
		"OBSERVA_EVIDENCE_STORAGE_SECRET_KEY_ENV",
		"OBSERVA_EVIDENCE_STORAGE_REQUEST_TIMEOUT",

		"OBSERVA_LOGGER_LEVEL",
		"OBSERVA_LOGGER_FORMAT",
		"OBSERVA_LOGGER_ADD_SOURCE",
	}

	for _, key := range keys {
		t.Setenv(key, "")
	}
}

// validConfigJSON represents a complete, valid local development configuration.
// All deployment-specific mandatory values are explicitly supplied.
const validConfigJSON = `{
	"service": "Observa Ingestion Test",
	"environment": "development",

	"http": {
		"address": "127.0.0.1:8080",
		"read_header_timeout": "5s",
		"read_timeout": "15s",
		"write_timeout": "15s",
		"idle_timeout": "60s",
		"shutdown_timeout": "15s",
		"publish_timeout": "5s",
		"max_body_bytes": 1048576
	},

	"development": {
		"allow_unauthenticated": true,
		"tenant_id": "tenant-test",
		"source_id": "source-test"
	},

	"kafka": {
		"brokers": ["127.0.0.1:9092"],
		"topic": "observa.events.v1",
		"delivery_timeout": "5s",
		"sasl_mechanism": "",
		"tls": false,
		"username_secret_key": "kafka_username",
		"password_secret_key": "kafka_password"
	},

	"vault": {
		"enabled": false,
		"address": "http://127.0.0.1:8200",
		"kv_v2_path": "observa/ingestion",
		"token_env": "VAULT_TOKEN",
		"request_timeout": "3s",
		"skip_tls_verify": false
	},

	"tenant_rate_limit": {
		"requests": 100,
		"window": "1m",
		"redis_address": "127.0.0.1:6380",
		"redis_username_env": "OBSERVA_TENANT_RATE_LIMIT_REDIS_USERNAME",
		"redis_password_env": "OBSERVA_TENANT_RATE_LIMIT_REDIS_PASSWORD",
		"redis_db": 0,
		"redis_tls": false,
		"dial_timeout": "2s"
	},

	"evidence_storage": {
		"enabled": true,
		"endpoint": "http://127.0.0.1:9000",
		"region": "us-east-1",
		"bucket": "observa-raw-evidence",
		"access_key_env": "OBSERVA_RUSTFS_ACCESS_KEY",
		"secret_key_env": "OBSERVA_RUSTFS_SECRET_KEY",
		"request_timeout": "5s"
	},

	"logger": {
		"level": "info",
		"format": "json",
		"add_source": true
	}
}`

// validDevelopmentConfig returns a valid configuration for direct Validate tests.
func validDevelopmentConfig() Config {
	return Config{
		Service:     "Observa Ingestion Test",
		Environment: "development",

		HTTP: HTTPConfig{
			Address:           "127.0.0.1:8080",
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       15 * time.Second,
			WriteTimeout:      15 * time.Second,
			IdleTimeout:       60 * time.Second,
			ShutdownTimeout:   15 * time.Second,
			PublishTimeout:    5 * time.Second,
			MaxBodyBytes:      1 << 20,
		},

		Development: DevelopmentConfig{
			AllowUnauthenticated: true,
			TenantID:             "tenant-test",
			SourceID:             "source-test",
		},

		Kafka: KafkaConfig{
			Brokers:           []string{"127.0.0.1:9092"},
			Topic:             "observa.events.v1",
			DeliveryTimeout:   5 * time.Second,
			UsernameSecretKey: "kafka_username",
			PasswordSecretKey: "kafka_password",
		},

		Vault: VaultConfig{
			Address:        "http://127.0.0.1:8200",
			KVV2Path:       "observa/ingestion",
			TokenEnv:       "VAULT_TOKEN",
			RequestTimeout: 3 * time.Second,
		},

		TenantRateLimit: TenantRateLimitConfig{
			Requests:         100,
			Window:           time.Minute,
			RedisAddress:     "127.0.0.1:6380",
			RedisUsernameEnv: "OBSERVA_TENANT_RATE_LIMIT_REDIS_USERNAME",
			RedisPasswordEnv: "OBSERVA_TENANT_RATE_LIMIT_REDIS_PASSWORD",
			RedisDB:          0,
			DialTimeout:      2 * time.Second,
		},

		EvidenceStorage: EvidenceStorageConfig{
			Enabled:        true,
			Endpoint:       "http://127.0.0.1:9000",
			Region:         "us-east-1",
			Bucket:         "observa-raw-evidence",
			AccessKeyEnv:   "OBSERVA_RUSTFS_ACCESS_KEY",
			SecretKeyEnv:   "OBSERVA_RUSTFS_SECRET_KEY",
			RequestTimeout: 5 * time.Second,
		},

		Logger: LoggerConfig{
			Level:     "info",
			Format:    "json",
			AddSource: true,
		},
	}
}

func validProductionConfig() Config {
	cfg := validDevelopmentConfig()

	cfg.Environment = "production"
	cfg.Development.AllowUnauthenticated = false

	cfg.HTTP.Address = ":8080"

	cfg.Kafka.TLS = true
	cfg.TenantRateLimit.RedisTLS = true

	cfg.EvidenceStorage.Endpoint = "https://object-store.example.internal"

	return cfg
}

func assertValidationError(t *testing.T, cfg Config, expected string) {
	t.Helper()

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error, got nil")
	}

	if expected != "" && !strings.Contains(err.Error(), expected) {
		t.Fatalf(
			"expected error containing %q, got %q",
			expected,
			err.Error(),
		)
	}
}

// -----------------------------------------------------------------------------
// Configuration loading
// -----------------------------------------------------------------------------

func TestLoadValidDevelopmentConfiguration(t *testing.T) {
	isolateConfigEnvironment(t)

	cfg, err := Load(writeConfig(t, validConfigJSON))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.Service != "Observa Ingestion Test" {
		t.Fatalf("service = %q", cfg.Service)
	}

	if cfg.Environment != "development" {
		t.Fatalf("environment = %q", cfg.Environment)
	}

	if cfg.Kafka.Topic != "observa.events.v1" {
		t.Fatalf("Kafka topic = %q", cfg.Kafka.Topic)
	}

	if len(cfg.Kafka.Brokers) != 1 ||
		cfg.Kafka.Brokers[0] != "127.0.0.1:9092" {
		t.Fatalf("Kafka brokers = %v", cfg.Kafka.Brokers)
	}

	if cfg.HTTP.ReadTimeout != 15*time.Second {
		t.Fatalf("HTTP read timeout = %s", cfg.HTTP.ReadTimeout)
	}

	if !cfg.EvidenceStorage.Enabled {
		t.Fatal("evidence storage should be enabled")
	}
}

func TestLoadRejectsMissingExplicitConfigurationFile(t *testing.T) {
	isolateConfigEnvironment(t)

	missingPath := filepath.Join(t.TempDir(), "does-not-exist.json")

	_, err := Load(missingPath)
	if err == nil {
		t.Fatal("expected missing explicit configuration file to fail")
	}

	if !strings.Contains(err.Error(), "read configuration file") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadRejectsUnknownTopLevelField(t *testing.T) {
	isolateConfigEnvironment(t)

	content := strings.TrimSuffix(validConfigJSON, "}") +
		`, "unexpected_field": true}`

	_, err := Load(writeConfig(t, content))
	if err == nil {
		t.Fatal("expected unknown top-level field to be rejected")
	}
}

func TestLoadRejectsUnknownNestedField(t *testing.T) {
	isolateConfigEnvironment(t)

	content := strings.Replace(
		validConfigJSON,
		`"topic": "observa.events.v1",`,
		`"topic": "observa.events.v1", "unexpected_kafka_field": true,`,
		1,
	)

	_, err := Load(writeConfig(t, content))
	if err == nil {
		t.Fatal("expected unknown nested Kafka field to be rejected")
	}
}

func TestLoadRejectsUnknownTenantRateLimitField(t *testing.T) {
	isolateConfigEnvironment(t)

	content := strings.Replace(
		validConfigJSON,
		`"requests": 100,`,
		`"requests": 100, "backend": "unknown",`,
		1,
	)

	_, err := Load(writeConfig(t, content))
	if err == nil {
		t.Fatal("expected unknown tenant rate-limit field to be rejected")
	}
}

func TestLoadRejectsInvalidDuration(t *testing.T) {
	isolateConfigEnvironment(t)

	content := strings.Replace(
		validConfigJSON,
		`"read_timeout": "15s"`,
		`"read_timeout": "tomorrow"`,
		1,
	)

	_, err := Load(writeConfig(t, content))
	if err == nil {
		t.Fatal("expected invalid duration to be rejected")
	}
}

func TestLoadRejectsMalformedJSON(t *testing.T) {
	isolateConfigEnvironment(t)

	_, err := Load(writeConfig(t, `{"service":`))
	if err == nil {
		t.Fatal("expected malformed JSON to be rejected")
	}
}

// -----------------------------------------------------------------------------
// Environment variable behaviour
// -----------------------------------------------------------------------------

func TestEnvironmentOverridesConfigurationFile(t *testing.T) {
	isolateConfigEnvironment(t)

	t.Setenv("OBSERVA_HTTP_ADDRESS", "127.0.0.1:8181")
	t.Setenv(
		"OBSERVA_KAFKA_BROKERS",
		"127.0.0.1:9092,127.0.0.1:9094",
	)
	t.Setenv("OBSERVA_HTTP_READ_TIMEOUT", "21s")

	cfg, err := Load(writeConfig(t, validConfigJSON))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.HTTP.Address != "127.0.0.1:8181" {
		t.Fatalf("HTTP address = %q", cfg.HTTP.Address)
	}

	if len(cfg.Kafka.Brokers) != 2 {
		t.Fatalf("Kafka brokers = %v; expected 2 brokers", cfg.Kafka.Brokers)
	}

	if cfg.Kafka.Brokers[0] != "127.0.0.1:9092" ||
		cfg.Kafka.Brokers[1] != "127.0.0.1:9094" {
		t.Fatalf("Kafka brokers = %v", cfg.Kafka.Brokers)
	}

	if cfg.HTTP.ReadTimeout != 21*time.Second {
		t.Fatalf("HTTP read timeout = %s", cfg.HTTP.ReadTimeout)
	}
}

func TestEnvironmentCanSupplyKeyAbsentFromConfigurationFile(t *testing.T) {
	isolateConfigEnvironment(t)

	t.Setenv("OBSERVA_HTTP_ADDRESS", "127.0.0.1:8181")

	content := strings.Replace(
		validConfigJSON,
		`"address": "127.0.0.1:8080",`,
		"",
		1,
	)

	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.HTTP.Address != "127.0.0.1:8181" {
		t.Fatalf(
			"HTTP address = %q; expected environment-only value",
			cfg.HTTP.Address,
		)
	}
}

func TestLoadRejectsInvalidEnvironmentDuration(t *testing.T) {
	isolateConfigEnvironment(t)

	t.Setenv("OBSERVA_HTTP_READ_TIMEOUT", "not-a-duration")

	_, err := Load(writeConfig(t, validConfigJSON))
	if err == nil {
		t.Fatal("expected invalid environment duration to be rejected")
	}
}

func TestLoadRejectsInvalidEnvironmentBoolean(t *testing.T) {
	isolateConfigEnvironment(t)

	t.Setenv("OBSERVA_VAULT_ENABLED", "not-a-boolean")

	_, err := Load(writeConfig(t, validConfigJSON))
	if err == nil {
		t.Fatal("expected invalid environment boolean to be rejected")
	}
}

// -----------------------------------------------------------------------------
// Defaults
// -----------------------------------------------------------------------------

func TestDefaultsProvideTechnicalDefaults(t *testing.T) {
	v := viper.New()
	setDefaults(v)

	tests := []struct {
		key  string
		want any
	}{
		{"service", "Observa Ingestion Service"},
		{"http.read_header_timeout", "5s"},
		{"http.read_timeout", "15s"},
		{"http.write_timeout", "15s"},
		{"http.idle_timeout", "60s"},
		{"http.shutdown_timeout", "15s"},
		{"http.publish_timeout", "5s"},
		{"http.max_body_bytes", int64(1 << 20)},
		{"kafka.delivery_timeout", "5s"},
		{"vault.request_timeout", "3s"},
		{"vault.token_env", "VAULT_TOKEN"},
		{"tenant_rate_limit.dial_timeout", "2s"},
		{"evidence_storage.request_timeout", "5s"},
		{"logger.level", "info"},
		{"logger.format", "json"},
	}

	for _, tc := range tests {
		t.Run(tc.key, func(t *testing.T) {
			if !v.IsSet(tc.key) {
				t.Fatalf("expected default for %q", tc.key)
			}

			if got := v.Get(tc.key); got == nil {
				t.Fatalf("default %q returned nil", tc.key)
			}
		})
	}
}

func TestDefaultsDoNotHideRequiredDeploymentConfiguration(t *testing.T) {
	v := viper.New()
	setDefaults(v)

	requiredKeys := []string{
		"http.address",
		"kafka.brokers",
		"kafka.topic",
		"tenant_rate_limit.requests",
		"tenant_rate_limit.window",
		"tenant_rate_limit.redis_address",
		"evidence_storage.enabled",
		"evidence_storage.endpoint",
		"evidence_storage.region",
		"evidence_storage.bucket",
	}

	for _, key := range requiredKeys {
		if v.IsSet(key) {
			t.Errorf(
				"deployment-specific key %q must not have a default",
				key,
			)
		}
	}
}

// -----------------------------------------------------------------------------
// Valid configuration scenarios
// -----------------------------------------------------------------------------

func TestValidateAcceptsValidDevelopmentConfiguration(t *testing.T) {
	cfg := validDevelopmentConfig()

	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid development configuration rejected: %v", err)
	}
}

func TestValidateAcceptsGatewayAuthenticatedProductionConfiguration(t *testing.T) {
	cfg := validProductionConfig()

	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid production configuration rejected: %v", err)
	}
}

func TestValidateAcceptsHTTPWildcardBindForAuthenticatedService(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.Development.AllowUnauthenticated = false
	cfg.HTTP.Address = ":8080"

	if err := cfg.Validate(); err != nil {
		t.Fatalf("wildcard HTTP bind should be accepted: %v", err)
	}
}

func TestValidateAcceptsSCRAMWithTLSAndVault(t *testing.T) {
	cfg := validProductionConfig()

	cfg.Vault.Enabled = true
	cfg.Vault.Address = "https://vault.example.internal:8200"
	cfg.Kafka.SASLMechanism = "SCRAM-SHA-512"
	cfg.Kafka.TLS = true

	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid SCRAM configuration rejected: %v", err)
	}
}

// -----------------------------------------------------------------------------
// Service and environment validation
// -----------------------------------------------------------------------------

func TestValidateRejectsMissingService(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.Service = ""

	assertValidationError(t, cfg, "service")
}

func TestValidateRejectsMissingEnvironment(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.Environment = ""

	assertValidationError(t, cfg, "environment")
}

func TestValidateRejectsEnvironmentWithSurroundingWhitespace(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.Environment = " development "

	assertValidationError(t, cfg, "whitespace")
}

// -----------------------------------------------------------------------------
// HTTP validation
// -----------------------------------------------------------------------------

func TestValidateRejectsInvalidHTTPAddress(t *testing.T) {
	tests := []struct {
		name    string
		address string
	}{
		{"empty", ""},
		{"missing port", "127.0.0.1"},
		{"invalid port", "127.0.0.1:abc"},
		{"zero port", "127.0.0.1:0"},
		{"port too large", "127.0.0.1:65536"},
		{"surrounding whitespace", " 127.0.0.1:8080 "},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validDevelopmentConfig()
			cfg.HTTP.Address = tc.address

			assertValidationError(t, cfg, "http.address")
		})
	}
}

func TestValidateRejectsHTTPBodySizeOutsideLimits(t *testing.T) {
	tests := []struct {
		name string
		size int64
	}{
		{"zero", 0},
		{"negative", -1},
		{"over 16 MiB", 16<<20 + 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validDevelopmentConfig()
			cfg.HTTP.MaxBodyBytes = tc.size

			assertValidationError(t, cfg, "http.max_body_bytes")
		})
	}
}

func TestValidateRejectsNonPositiveTimeouts(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{"read header timeout", func(c *Config) { c.HTTP.ReadHeaderTimeout = 0 }},
		{"read timeout", func(c *Config) { c.HTTP.ReadTimeout = 0 }},
		{"write timeout", func(c *Config) { c.HTTP.WriteTimeout = 0 }},
		{"idle timeout", func(c *Config) { c.HTTP.IdleTimeout = 0 }},
		{"shutdown timeout", func(c *Config) { c.HTTP.ShutdownTimeout = 0 }},
		{"publish timeout", func(c *Config) { c.HTTP.PublishTimeout = 0 }},
		{"Kafka delivery timeout", func(c *Config) { c.Kafka.DeliveryTimeout = 0 }},
		{"Vault request timeout", func(c *Config) { c.Vault.RequestTimeout = 0 }},
		{"Redis dial timeout", func(c *Config) { c.TenantRateLimit.DialTimeout = 0 }},
		{"evidence request timeout", func(c *Config) { c.EvidenceStorage.RequestTimeout = 0 }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validDevelopmentConfig()
			tc.mutate(&cfg)

			assertValidationError(t, cfg, "positive")
		})
	}
}

func TestValidateRejectsUnauthenticatedModeOutsideDevelopment(t *testing.T) {
	cfg := validProductionConfig()
	cfg.Development.AllowUnauthenticated = true

	assertValidationError(t, cfg, "environment=development")
}

func TestValidateRejectsUnauthenticatedModeWithoutTenantIdentity(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{"missing tenant ID", func(c *Config) { c.Development.TenantID = "" }},
		{"missing source ID", func(c *Config) { c.Development.SourceID = "" }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validDevelopmentConfig()
			tc.mutate(&cfg)

			assertValidationError(t, cfg, "tenant_id and development.source_id")
		})
	}
}

func TestValidateRejectsUnauthenticatedModeOnNonLoopbackAddress(t *testing.T) {
	tests := []string{
		"0.0.0.0:8080",
		"localhost:8080",
		"192.168.1.10:8080",
	}

	for _, address := range tests {
		t.Run(address, func(t *testing.T) {
			cfg := validDevelopmentConfig()
			cfg.HTTP.Address = address

			assertValidationError(t, cfg, "127.0.0.1 or ::1")
		})
	}
}

func TestValidateAcceptsUnauthenticatedContainerBindWhenOptedIn(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.HTTP.Address = "0.0.0.0:8080"
	cfg.Development.AllowNonLoopbackBind = true

	if err := cfg.Validate(); err != nil {
		t.Fatalf("unexpected validation error: %v", err)
	}
}

func TestValidateRejectsNonLoopbackOptInOutsideDevelopment(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.Environment = "production"
	cfg.HTTP.Address = "0.0.0.0:8080"
	cfg.Development.AllowNonLoopbackBind = true

	// The opt-in never relaxes the rule that unauthenticated mode is
	// development-only.
	assertValidationError(t, cfg, "only when environment=development")
}

func TestEnvironmentEnablesNonLoopbackBind(t *testing.T) {
	isolateConfigEnvironment(t)

	t.Setenv("OBSERVA_HTTP_ADDRESS", "0.0.0.0:8080")
	t.Setenv("OBSERVA_DEVELOPMENT_ALLOW_NON_LOOPBACK_BIND", "true")

	cfg, err := Load(writeConfig(t, validConfigJSON))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !cfg.Development.AllowNonLoopbackBind || cfg.HTTP.Address != "0.0.0.0:8080" {
		t.Fatalf("environment overrides were not applied: %+v", cfg.Development)
	}
}

// -----------------------------------------------------------------------------
// Kafka validation
// -----------------------------------------------------------------------------

func TestValidateRejectsMissingKafkaBrokers(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.Kafka.Brokers = nil

	assertValidationError(t, cfg, "at least one Kafka broker")
}

func TestValidateRejectsInvalidKafkaBrokerAddresses(t *testing.T) {
	tests := []string{
		"",
		"127.0.0.1",
		"127.0.0.1:abc",
		"127.0.0.1:0",
		"127.0.0.1:65536",
		" 127.0.0.1:9092 ",
	}

	for _, broker := range tests {
		t.Run(broker, func(t *testing.T) {
			cfg := validDevelopmentConfig()
			cfg.Kafka.Brokers = []string{broker}

			assertValidationError(t, cfg, "kafka.brokers[0]")
		})
	}
}

func TestValidateRejectsInvalidKafkaTopics(t *testing.T) {
	tests := []struct {
		name  string
		topic string
	}{
		{"empty", ""},
		{"whitespace", " observa.events "},
		{"contains spaces", "observa events"},
		{"contains slash", "observa/events"},
		{"dot only", "."},
		{"double dot", ".."},
		{"too long", strings.Repeat("a", 250)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validDevelopmentConfig()
			cfg.Kafka.Topic = tc.topic

			assertValidationError(t, cfg, "kafka.topic")
		})
	}
}

func TestValidateRejectsUnsupportedSASLMechanism(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.Kafka.SASLMechanism = "SCRAM-SHA-1"

	assertValidationError(t, cfg, "unsupported Kafka SASL mechanism")
}

func TestValidateRejectsSASLPlainWithoutTLS(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.Kafka.SASLMechanism = "PLAIN"

	assertValidationError(t, cfg, "PLAIN requires kafka.tls=true")
}

func TestValidateRequiresKafkaTLSOutsideDevelopment(t *testing.T) {
	cfg := validProductionConfig()
	cfg.Kafka.TLS = false

	assertValidationError(t, cfg, "kafka.tls")
}

// -----------------------------------------------------------------------------
// Vault validation
// -----------------------------------------------------------------------------

func TestValidateRejectsVaultTLSVerificationBypassOutsideDevelopment(t *testing.T) {
	cfg := validProductionConfig()
	cfg.Vault.SkipTLSVerify = true

	assertValidationError(t, cfg, "vault.skip_tls_verify")
}

func TestValidateRejectsVaultHTTPOutsideDevelopment(t *testing.T) {
	cfg := validProductionConfig()

	cfg.Vault.Enabled = true
	cfg.Vault.Address = "http://vault.example.internal:8200"
	cfg.Kafka.SASLMechanism = "SCRAM-SHA-512"

	assertValidationError(t, cfg, "vault.address must use HTTPS")
}

func TestValidateRejectsInvalidVaultURL(t *testing.T) {
	cfg := validDevelopmentConfig()

	cfg.Vault.Enabled = true
	cfg.Vault.Address = "not-a-url"
	cfg.Kafka.SASLMechanism = "PLAIN"
	cfg.Kafka.TLS = true

	assertValidationError(t, cfg, "vault.address")
}

func TestValidateRejectsInvalidVaultPaths(t *testing.T) {
	tests := []string{
		"",
		"/observa/ingestion",
		"observa/ingestion/",
		"secret/observa/ingestion",
		"secret/data/observa/ingestion",
		"observa/../other",
		"observa//ingestion",
		"observa\\ingestion",
	}

	for _, path := range tests {
		t.Run(path, func(t *testing.T) {
			cfg := validDevelopmentConfig()
			cfg.Vault.Enabled = true
			cfg.Kafka.SASLMechanism = "PLAIN"
			cfg.Kafka.TLS = true
			cfg.Vault.KVV2Path = path

			assertValidationError(t, cfg, "vault.kv_v2_path")
		})
	}
}

func TestValidateRequiresSASLWhenVaultIsEnabled(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.Vault.Enabled = true

	assertValidationError(t, cfg, "sasl_mechanism")
}

func TestValidateRequiresVaultWhenKafkaSASLIsEnabled(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.Kafka.SASLMechanism = "SCRAM-SHA-512"
	cfg.Kafka.TLS = true

	assertValidationError(t, cfg, "Vault is disabled")
}

func TestValidateRejectsMissingVaultSecretKeys(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{"username key", func(c *Config) { c.Kafka.UsernameSecretKey = "" }},
		{"password key", func(c *Config) { c.Kafka.PasswordSecretKey = "" }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validDevelopmentConfig()
			cfg.Vault.Enabled = true
			cfg.Kafka.SASLMechanism = "PLAIN"
			cfg.Kafka.TLS = true
			tc.mutate(&cfg)

			assertValidationError(t, cfg, "secret_key")
		})
	}
}

func TestValidateRejectsInvalidVaultTokenEnvironmentName(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.Vault.Enabled = true
	cfg.Kafka.SASLMechanism = "PLAIN"
	cfg.Kafka.TLS = true
	cfg.Vault.TokenEnv = "INVALID-TOKEN-NAME"

	assertValidationError(t, cfg, "vault.token_env")
}

// -----------------------------------------------------------------------------
// Redis rate-limit validation
// -----------------------------------------------------------------------------

func TestValidateRejectsInvalidRedisAddress(t *testing.T) {
	tests := []string{
		"",
		"localhost",
		"localhost:abc",
		"localhost:0",
		"localhost:65536",
		" localhost:6379 ",
	}

	for _, address := range tests {
		t.Run(address, func(t *testing.T) {
			cfg := validDevelopmentConfig()
			cfg.TenantRateLimit.RedisAddress = address

			assertValidationError(t, cfg, "tenant_rate_limit.redis_address")
		})
	}
}

func TestValidateRejectsInvalidRedisDatabase(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.TenantRateLimit.RedisDB = -1

	assertValidationError(t, cfg, "redis_db")
}

func TestValidateRejectsInvalidTenantQuota(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{"zero requests", func(c *Config) { c.TenantRateLimit.Requests = 0 }},
		{"negative requests", func(c *Config) { c.TenantRateLimit.Requests = -1 }},
		{"zero window", func(c *Config) { c.TenantRateLimit.Window = 0 }},
		{"negative window", func(c *Config) { c.TenantRateLimit.Window = -time.Second }},
		{"sub-millisecond window", func(c *Config) { c.TenantRateLimit.Window = time.Microsecond }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validDevelopmentConfig()
			tc.mutate(&cfg)

			assertValidationError(t, cfg, "tenant_rate_limit")
		})
	}
}

func TestValidateRejectsInvalidRedisCredentialEnvironmentNames(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{
			"username environment name",
			func(c *Config) {
				c.TenantRateLimit.RedisUsernameEnv = "REDIS-USERNAME"
			},
		},
		{
			"password environment name",
			func(c *Config) {
				c.TenantRateLimit.RedisPasswordEnv = "REDIS PASSWORD"
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validDevelopmentConfig()
			tc.mutate(&cfg)

			assertValidationError(t, cfg, "valid environment variable name")
		})
	}
}

func TestValidateRequiresRedisTLSOutsideDevelopment(t *testing.T) {
	cfg := validProductionConfig()
	cfg.TenantRateLimit.RedisTLS = false

	assertValidationError(t, cfg, "redis_tls")
}

// -----------------------------------------------------------------------------
// Evidence storage validation
// -----------------------------------------------------------------------------

func TestValidateRejectsDisabledEvidenceStorage(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.EvidenceStorage.Enabled = false

	assertValidationError(t, cfg, "evidence_storage.enabled")
}

func TestValidateRejectsInvalidEvidenceStorageEndpoint(t *testing.T) {
	tests := []string{
		"",
		"localhost:9000",
		"file:///tmp/evidence",
		"http://",
		"http://user:password@localhost:9000",
		"http://localhost:9000?token=secret",
		"http://localhost:9000#fragment",
	}

	for _, endpoint := range tests {
		t.Run(endpoint, func(t *testing.T) {
			cfg := validDevelopmentConfig()
			cfg.EvidenceStorage.Endpoint = endpoint

			assertValidationError(t, cfg, "evidence_storage.endpoint")
		})
	}
}

func TestValidateRequiresEvidenceHTTPSOutsideDevelopment(t *testing.T) {
	cfg := validProductionConfig()
	cfg.EvidenceStorage.Endpoint = "http://object-store.example.internal"

	assertValidationError(t, cfg, "must use HTTPS")
}

func TestValidateRequiresEvidenceStorageMetadata(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{"region", func(c *Config) { c.EvidenceStorage.Region = "" }},
		{"bucket", func(c *Config) { c.EvidenceStorage.Bucket = "" }},
		{"access key env", func(c *Config) { c.EvidenceStorage.AccessKeyEnv = "" }},
		{"secret key env", func(c *Config) { c.EvidenceStorage.SecretKeyEnv = "" }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validDevelopmentConfig()
			tc.mutate(&cfg)

			assertValidationError(t, cfg, "evidence_storage")
		})
	}
}

func TestValidateRejectsInvalidEvidenceCredentialEnvironmentNames(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.EvidenceStorage.AccessKeyEnv = "RUSTFS-ACCESS-KEY"

	assertValidationError(t, cfg, "valid environment variable name")
}

// -----------------------------------------------------------------------------
// Logger validation
// -----------------------------------------------------------------------------

func TestValidateRejectsInvalidLoggerLevel(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.Logger.Level = "trace"

	assertValidationError(t, cfg, "logger.level")
}

func TestValidateRejectsInvalidLoggerFormat(t *testing.T) {
	cfg := validDevelopmentConfig()
	cfg.Logger.Format = "yaml"

	assertValidationError(t, cfg, "logger.format")
}
