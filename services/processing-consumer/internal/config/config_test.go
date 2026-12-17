package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func d(v time.Duration) Duration { return Duration(v) }

// validConfig returns a production-shaped configuration that passes
// validation: https endpoints, dual sinks and a consistent timeout budget.
func validConfig() Config {
	return Config{
		Service:     "processing-consumer",
		Environment: "production",
		HTTP: HTTPConfig{
			Address:           "0.0.0.0:8081",
			ReadHeaderTimeout: d(5 * time.Second),
			ShutdownTimeout:   d(2 * time.Minute),
		},
		Kafka: KafkaConfig{
			Brokers:       []string{"kafka-1:9093"},
			SASLMechanism: "SCRAM-SHA-512",
			Username:      "processing",
			PasswordEnv:   "KAFKA_PASSWORD",
			TLS:           true,
		},
		Iceberg: IcebergConfig{
			Enabled:      true,
			CatalogURI:   "https://polaris.internal/api/catalog",
			CatalogName:  "observa",
			Warehouse:    "observa",
			Namespace:    "observa",
			Table:        "events",
			ClientID:     "processing",
			ClientSecret: "POLARIS_SECRET",
			S3Bucket:     "warehouse",
		},
		ClickHouse: ClickHouseConfig{
			Enabled:        true,
			Endpoint:       "https://clickhouse.internal:8443",
			Database:       "observa",
			Table:          "normalized_events",
			Username:       "writer",
			PasswordEnv:    "CLICKHOUSE_PASSWORD",
			RequestTimeout: d(10 * time.Second),
			MaxBatchRows:   1000,
		},
		Consumer: ConsumerConfig{
			GroupID:                "processing",
			Topics:                 []string{"observa.events.v1"},
			ClientID:               "processing-1",
			MinFetchBytes:          1,
			MaxFetchBytes:          50 << 20,
			MaxFetchPartitionBytes: 10 << 20,
			MaxConcurrentFetches:   4,
			SessionTimeout:         d(45 * time.Second),
			HeartbeatInterval:      d(3 * time.Second),
			RebalanceTimeout:       d(2 * time.Minute),
			FetchMaxWait:           d(500 * time.Millisecond),
			StartOffset:            "earliest",
			DLQTopic:               "observa.events.dlq.v1",
			MaxAttempts:            3,
			RetryInitialBackoff:    d(time.Second),
			RetryMaxBackoff:        d(4 * time.Second),
			AttemptTimeout:         d(15 * time.Second),
		},
		Logger: LoggerConfig{Level: "info", Format: "json"},
	}
}

func TestValidConfigurationPasses(t *testing.T) {
	if err := validConfig().Validate(); err != nil {
		t.Fatalf("valid configuration rejected: %v", err)
	}
}

func TestValidationRejectsUnsafeConfiguration(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Config)
		message string
	}{
		{"missing attempt timeout", func(c *Config) { c.Consumer.AttemptTimeout = 0 }, "consumer.attempt_timeout must be positive"},
		{"negative attempt timeout", func(c *Config) { c.Consumer.AttemptTimeout = d(-time.Second) }, "consumer.attempt_timeout must be positive"},
		{"attempt timeout below Kafka delivery minimum", func(c *Config) { c.Consumer.AttemptTimeout = d(500 * time.Millisecond) }, "consumer.attempt_timeout must be at least 1s"},
		{"clickhouse request longer than attempt", func(c *Config) { c.ClickHouse.RequestTimeout = d(16 * time.Second) }, "clickhouse.request_timeout must not exceed consumer.attempt_timeout"},
		{"plain http vault outside development", func(c *Config) {
			c.Vault = VaultConfig{Enabled: true, Address: "http://vault:8200", KVV2Path: "kafka", TokenEnv: "VAULT_TOKEN", RequestTimeout: d(time.Second), UsernameSecretKey: "u", PasswordSecretKey: "p"}
		}, "vault.address must use https outside development"},
		{"plain http clickhouse outside development", func(c *Config) { c.ClickHouse.Endpoint = "http://clickhouse:8123" }, "clickhouse.endpoint must use https"},
		{"plain http polaris outside development", func(c *Config) { c.Iceberg.CatalogURI = "http://polaris:8181/api/catalog" }, "iceberg.catalog_uri must use https"},
		{"vault TLS verification disabled outside development", func(c *Config) { c.Vault.SkipTLSVerify = true }, "only in development"},
		{"heartbeat not below session", func(c *Config) { c.Consumer.HeartbeatInterval = c.Consumer.SessionTimeout }, "heartbeat_interval"},
		{"too many attempts", func(c *Config) { c.Consumer.MaxAttempts = 11 }, "max_attempts"},
		{"backoff max below initial", func(c *Config) { c.Consumer.RetryMaxBackoff = d(time.Millisecond) }, "backoff"},
		{"clickhouse without iceberg", func(c *Config) { c.Iceberg.Enabled = false }, "requires iceberg.enabled"},
		{"dry-run with durable sinks", func(c *Config) { c.Consumer.DryRun = true }, "dry_run must be false"},
		{"missing DLQ topic", func(c *Config) { c.Consumer.DLQTopic = "" }, "dlq_topic is required"},
		{"DLQ equals input topic", func(c *Config) { c.Consumer.DLQTopic = "observa.events.v1" }, "must not be one of the input topics"},
		{"PLAIN without TLS", func(c *Config) { c.Kafka.SASLMechanism = "PLAIN"; c.Kafka.TLS = false }, "PLAIN requires TLS"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := validConfig()
			tc.mutate(&c)

			err := c.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("expected error containing %q, got %v", tc.message, err)
			}
		})
	}
}

func TestHTTPSErrorsDoNotEchoEndpoints(t *testing.T) {
	c := validConfig()
	c.ClickHouse.Endpoint = "http://user:secret@clickhouse:8123"

	err := c.Validate()
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("endpoint leaked into validation error: %v", err)
	}
}

func TestDevelopmentPermitsLocalPlainHTTPAndSkipVerify(t *testing.T) {
	c := validConfig()
	c.Environment = "development"
	c.ClickHouse.Endpoint = "http://localhost:8123"
	c.Iceberg.CatalogURI = "http://localhost:8181/api/catalog"
	c.Vault = VaultConfig{
		Enabled: true, Address: "http://localhost:8200", KVV2Path: "kafka", TokenEnv: "VAULT_TOKEN",
		RequestTimeout: d(time.Second), SkipTLSVerify: true, UsernameSecretKey: "u", PasswordSecretKey: "p",
	}

	if err := c.Validate(); err != nil {
		t.Fatalf("development configuration rejected: %v", err)
	}
}

func TestLoadRequiresAttemptTimeout(t *testing.T) {
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "OBSERVA_PROCESSING_") || strings.HasPrefix(entry, "OBSERVA_ENVIRONMENT=") {
			t.Skip("OBSERVA_* environment variables would override the test file")
		}
	}

	const withoutAttemptTimeout = `{
  "service": "processing-consumer",
  "environment": "development",
  "http": {"address": "127.0.0.1:8081", "read_header_timeout": "5s", "shutdown_timeout": "2m"},
  "kafka": {"brokers": ["localhost:9092"]},
  "vault": {},
  "iceberg": {},
  "clickhouse": {},
  "consumer": {
    "group_id": "g", "topics": ["observa.events.v1"], "client_id": "c",
    "min_fetch_bytes": 1, "max_fetch_bytes": 1048576, "max_fetch_partition_bytes": 1048576,
    "max_concurrent_fetches": 1, "session_timeout": "45s", "heartbeat_interval": "3s",
    "rebalance_timeout": "2m", "fetch_max_wait": "500ms", "start_offset": "earliest",
    "dry_run": true, "max_attempts": 3, "retry_initial_backoff": "1s", "retry_max_backoff": "4s"
  },
  "logger": {"level": "info"}
}`
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(withoutAttemptTimeout), 0o600); err != nil {
		t.Fatal(err)
	}

	_, err := Load(path)
	if err == nil || !strings.Contains(err.Error(), "consumer.attempt_timeout must be positive") {
		t.Fatalf("expected missing attempt_timeout to be rejected, got %v", err)
	}

	withTimeout := strings.Replace(withoutAttemptTimeout, `"retry_max_backoff": "4s"`, `"retry_max_backoff": "4s", "attempt_timeout": "10s"`, 1)
	if err := os.WriteFile(path, []byte(withTimeout), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if time.Duration(cfg.Consumer.AttemptTimeout) != 10*time.Second {
		t.Fatalf("attempt_timeout = %s, want 10s", time.Duration(cfg.Consumer.AttemptTimeout))
	}
}
