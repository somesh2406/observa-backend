package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Service     string           `json:"service"`
	Environment string           `json:"environment"`
	HTTP        HTTPConfig       `json:"http"`
	Kafka       KafkaConfig      `json:"kafka"`
	Vault       VaultConfig      `json:"vault"`
	Iceberg     IcebergConfig    `json:"iceberg"`
	ClickHouse  ClickHouseConfig `json:"clickhouse"`
	Consumer    ConsumerConfig   `json:"consumer"`
	Logger      LoggerConfig     `json:"logger"`
}

type VaultConfig struct {
	Enabled           bool     `json:"enabled"`
	Address           string   `json:"address"`
	KVV2Path          string   `json:"kv_v2_path"`
	TokenEnv          string   `json:"token_env"`
	RequestTimeout    Duration `json:"request_timeout"`
	SkipTLSVerify     bool     `json:"skip_tls_verify"`
	UsernameSecretKey string   `json:"username_secret_key"`
	PasswordSecretKey string   `json:"password_secret_key"`
}

type IcebergConfig struct {
	Enabled      bool   `json:"enabled"`
	CatalogURI   string `json:"catalog_uri"`
	CatalogName  string `json:"catalog_name"`
	Warehouse    string `json:"warehouse"`
	Namespace    string `json:"namespace"`
	Table        string `json:"table"`
	ClientID     string `json:"client_id"`
	ClientSecret string `json:"client_secret_env"`
	S3Bucket     string `json:"s3_bucket"`
}

type ClickHouseConfig struct {
	Enabled        bool     `json:"enabled"`
	AutoCreate     bool     `json:"auto_create"`
	Endpoint       string   `json:"endpoint"`
	Database       string   `json:"database"`
	Table          string   `json:"table"`
	Username       string   `json:"username"`
	PasswordEnv    string   `json:"password_env"`
	RequestTimeout Duration `json:"request_timeout"`
	MaxBatchRows   int      `json:"max_batch_rows"`
}

type Duration time.Duration

func (d *Duration) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("duration must be a string: %w", err)
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}

type HTTPConfig struct {
	Address           string   `json:"address"`
	ReadHeaderTimeout Duration `json:"read_header_timeout"`
	ShutdownTimeout   Duration `json:"shutdown_timeout"`
}

type KafkaConfig struct {
	Brokers       []string `json:"brokers"`
	SASLMechanism string   `json:"sasl_mechanism"`
	Username      string   `json:"username"`
	PasswordEnv   string   `json:"password_env"`
	TLS           bool     `json:"tls"`
}

type ConsumerConfig struct {
	GroupID                string   `json:"group_id"`
	Topics                 []string `json:"topics"`
	ClientID               string   `json:"client_id"`
	MinFetchBytes          int32    `json:"min_fetch_bytes"`
	MaxFetchBytes          int32    `json:"max_fetch_bytes"`
	MaxFetchPartitionBytes int32    `json:"max_fetch_partition_bytes"`
	MaxConcurrentFetches   int      `json:"max_concurrent_fetches"`
	SessionTimeout         Duration `json:"session_timeout"`
	HeartbeatInterval      Duration `json:"heartbeat_interval"`
	RebalanceTimeout       Duration `json:"rebalance_timeout"`
	FetchMaxWait           Duration `json:"fetch_max_wait"`
	StartOffset            string   `json:"start_offset"`
	DryRun                 bool     `json:"dry_run"`
	DLQTopic               string   `json:"dlq_topic"`
	MaxAttempts            int      `json:"max_attempts"`
	RetryInitialBackoff    Duration `json:"retry_initial_backoff"`
	RetryMaxBackoff        Duration `json:"retry_max_backoff"`
	AttemptTimeout         Duration `json:"attempt_timeout"`
}

type LoggerConfig struct {
	Level     string `json:"level"`
	Format    string `json:"format"`
	AddSource bool   `json:"add_source"`
}

func Load(path string) (Config, error) {
	var cfg Config
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("read processing config: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("decode processing config: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return cfg, errors.New("processing config must contain exactly one JSON value")
		}
		return cfg, fmt.Errorf("decode trailing processing config data: %w", err)
	}
	if err := applyEnv(&cfg); err != nil {
		return cfg, err
	}
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func applyEnv(c *Config) error {
	get := func(key, fallback string) string {
		if v, ok := os.LookupEnv(key); ok {
			return v
		}
		return fallback
	}
	setDuration := func(key string, target *Duration) error {
		if v, ok := os.LookupEnv(key); ok {
			d, err := time.ParseDuration(v)
			if err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
			*target = Duration(d)
		}
		return nil
	}
	setInt := func(key string, target *int) error {
		if v, ok := os.LookupEnv(key); ok {
			n, err := strconv.Atoi(v)
			if err != nil {
				return fmt.Errorf("%s must be an integer: %w", key, err)
			}
			*target = n
		}
		return nil
	}
	setInt32 := func(key string, target *int32) error {
		if v, ok := os.LookupEnv(key); ok {
			n, err := strconv.ParseInt(v, 10, 32)
			if err != nil {
				return fmt.Errorf("%s must be an int32: %w", key, err)
			}
			*target = int32(n)
		}
		return nil
	}
	setBool := func(key string, target *bool) error {
		if v, ok := os.LookupEnv(key); ok {
			b, err := strconv.ParseBool(strings.TrimSpace(v))
			if err != nil {
				return fmt.Errorf("%s must be a boolean: %w", key, err)
			}
			*target = b
		}
		return nil
	}
	c.Environment = get("OBSERVA_ENVIRONMENT", c.Environment)
	c.HTTP.Address = get("OBSERVA_PROCESSING_HTTP_ADDRESS", c.HTTP.Address)
	c.Kafka.Brokers = split(get("OBSERVA_PROCESSING_KAFKA_BROKERS", strings.Join(c.Kafka.Brokers, ",")))
	c.Kafka.SASLMechanism = get("OBSERVA_PROCESSING_KAFKA_SASL_MECHANISM", c.Kafka.SASLMechanism)
	c.Kafka.Username = get("OBSERVA_PROCESSING_KAFKA_USERNAME", c.Kafka.Username)
	c.Kafka.PasswordEnv = get("OBSERVA_PROCESSING_KAFKA_PASSWORD_ENV", c.Kafka.PasswordEnv)
	c.Consumer.GroupID = get("OBSERVA_PROCESSING_KAFKA_GROUP_ID", c.Consumer.GroupID)
	c.Consumer.Topics = split(get("OBSERVA_PROCESSING_KAFKA_TOPICS", strings.Join(c.Consumer.Topics, ",")))
	c.Consumer.ClientID = get("OBSERVA_PROCESSING_KAFKA_CLIENT_ID", c.Consumer.ClientID)
	c.Consumer.DLQTopic = get("OBSERVA_PROCESSING_KAFKA_DLQ_TOPIC", c.Consumer.DLQTopic)
	c.Consumer.StartOffset = get("OBSERVA_PROCESSING_KAFKA_START_OFFSET", c.Consumer.StartOffset)
	c.Logger.Level = get("OBSERVA_PROCESSING_LOGGER_LEVEL", c.Logger.Level)
	c.Logger.Format = get("OBSERVA_PROCESSING_LOGGER_FORMAT", c.Logger.Format)
	c.Vault.Address = get("OBSERVA_PROCESSING_VAULT_ADDRESS", c.Vault.Address)
	c.Vault.KVV2Path = get("OBSERVA_PROCESSING_VAULT_KV_V2_PATH", c.Vault.KVV2Path)
	c.Vault.TokenEnv = get("OBSERVA_PROCESSING_VAULT_TOKEN_ENV", c.Vault.TokenEnv)
	c.Vault.UsernameSecretKey = get("OBSERVA_PROCESSING_VAULT_USERNAME_SECRET_KEY", c.Vault.UsernameSecretKey)
	c.Vault.PasswordSecretKey = get("OBSERVA_PROCESSING_VAULT_PASSWORD_SECRET_KEY", c.Vault.PasswordSecretKey)
	c.Iceberg.CatalogURI = get("OBSERVA_PROCESSING_ICEBERG_CATALOG_URI", c.Iceberg.CatalogURI)
	c.Iceberg.CatalogName = get("OBSERVA_PROCESSING_ICEBERG_CATALOG_NAME", c.Iceberg.CatalogName)
	c.Iceberg.Warehouse = get("OBSERVA_PROCESSING_ICEBERG_WAREHOUSE", c.Iceberg.Warehouse)
	c.Iceberg.Namespace = get("OBSERVA_PROCESSING_ICEBERG_NAMESPACE", c.Iceberg.Namespace)
	c.Iceberg.Table = get("OBSERVA_PROCESSING_ICEBERG_TABLE", c.Iceberg.Table)
	c.Iceberg.ClientID = get("OBSERVA_PROCESSING_ICEBERG_CLIENT_ID", c.Iceberg.ClientID)
	c.Iceberg.ClientSecret = get("OBSERVA_PROCESSING_ICEBERG_CLIENT_SECRET_ENV", c.Iceberg.ClientSecret)
	c.Iceberg.S3Bucket = get("OBSERVA_PROCESSING_ICEBERG_S3_BUCKET", c.Iceberg.S3Bucket)
	c.ClickHouse.Endpoint = get("OBSERVA_PROCESSING_CLICKHOUSE_ENDPOINT", c.ClickHouse.Endpoint)
	c.ClickHouse.Database = get("OBSERVA_PROCESSING_CLICKHOUSE_DATABASE", c.ClickHouse.Database)
	c.ClickHouse.Table = get("OBSERVA_PROCESSING_CLICKHOUSE_TABLE", c.ClickHouse.Table)
	c.ClickHouse.Username = get("OBSERVA_PROCESSING_CLICKHOUSE_USERNAME", c.ClickHouse.Username)
	c.ClickHouse.PasswordEnv = get("OBSERVA_PROCESSING_CLICKHOUSE_PASSWORD_ENV", c.ClickHouse.PasswordEnv)
	for _, item := range []struct {
		key    string
		target *bool
	}{{"OBSERVA_PROCESSING_KAFKA_TLS", &c.Kafka.TLS}, {"OBSERVA_PROCESSING_DRY_RUN", &c.Consumer.DryRun}, {"OBSERVA_PROCESSING_VAULT_ENABLED", &c.Vault.Enabled}, {"OBSERVA_PROCESSING_VAULT_SKIP_TLS_VERIFY", &c.Vault.SkipTLSVerify}, {"OBSERVA_PROCESSING_ICEBERG_ENABLED", &c.Iceberg.Enabled}, {"OBSERVA_PROCESSING_CLICKHOUSE_ENABLED", &c.ClickHouse.Enabled}, {"OBSERVA_PROCESSING_CLICKHOUSE_AUTO_CREATE", &c.ClickHouse.AutoCreate}} {
		if err := setBool(item.key, item.target); err != nil {
			return err
		}
	}
	for _, item := range []struct {
		key    string
		target *Duration
	}{{"OBSERVA_PROCESSING_HTTP_READ_HEADER_TIMEOUT", &c.HTTP.ReadHeaderTimeout}, {"OBSERVA_PROCESSING_HTTP_SHUTDOWN_TIMEOUT", &c.HTTP.ShutdownTimeout}, {"OBSERVA_PROCESSING_KAFKA_SESSION_TIMEOUT", &c.Consumer.SessionTimeout}, {"OBSERVA_PROCESSING_KAFKA_HEARTBEAT_INTERVAL", &c.Consumer.HeartbeatInterval}, {"OBSERVA_PROCESSING_KAFKA_REBALANCE_TIMEOUT", &c.Consumer.RebalanceTimeout}, {"OBSERVA_PROCESSING_KAFKA_FETCH_MAX_WAIT", &c.Consumer.FetchMaxWait}, {"OBSERVA_PROCESSING_RETRY_INITIAL_BACKOFF", &c.Consumer.RetryInitialBackoff}, {"OBSERVA_PROCESSING_RETRY_MAX_BACKOFF", &c.Consumer.RetryMaxBackoff}, {"OBSERVA_PROCESSING_ATTEMPT_TIMEOUT", &c.Consumer.AttemptTimeout}, {"OBSERVA_PROCESSING_VAULT_REQUEST_TIMEOUT", &c.Vault.RequestTimeout}, {"OBSERVA_PROCESSING_CLICKHOUSE_REQUEST_TIMEOUT", &c.ClickHouse.RequestTimeout}} {
		if err := setDuration(item.key, item.target); err != nil {
			return err
		}
	}
	for _, item := range []struct {
		key    string
		target *int
	}{{"OBSERVA_PROCESSING_MAX_ATTEMPTS", &c.Consumer.MaxAttempts}, {"OBSERVA_PROCESSING_MAX_CONCURRENT_FETCHES", &c.Consumer.MaxConcurrentFetches}, {"OBSERVA_PROCESSING_CLICKHOUSE_MAX_BATCH_ROWS", &c.ClickHouse.MaxBatchRows}} {
		if err := setInt(item.key, item.target); err != nil {
			return err
		}
	}
	for _, item := range []struct {
		key    string
		target *int32
	}{{"OBSERVA_PROCESSING_FETCH_MIN_BYTES", &c.Consumer.MinFetchBytes}, {"OBSERVA_PROCESSING_FETCH_MAX_BYTES", &c.Consumer.MaxFetchBytes}, {"OBSERVA_PROCESSING_FETCH_MAX_PARTITION_BYTES", &c.Consumer.MaxFetchPartitionBytes}} {
		if err := setInt32(item.key, item.target); err != nil {
			return err
		}
	}
	return nil
}

func split(v string) []string {
	var out []string
	for _, item := range strings.Split(v, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

func (c Config) Validate() error {
	// ---------------------------------------------------------
	// Service
	// ---------------------------------------------------------

	if strings.TrimSpace(c.Service) == "" {
		return errors.New("service is required")
	}

	if strings.TrimSpace(c.Environment) == "" {
		return errors.New("environment is required")
	}

	// ---------------------------------------------------------
	// HTTP
	// ---------------------------------------------------------

	if _, _, err := net.SplitHostPort(strings.TrimSpace(c.HTTP.Address)); err != nil {
		return fmt.Errorf("http.address must be host:port: %w", err)
	}

	if c.HTTP.ReadHeaderTimeout <= 0 {
		return errors.New("http.read_header_timeout must be positive")
	}

	if c.HTTP.ShutdownTimeout <= 0 {
		return errors.New("http.shutdown_timeout must be positive")
	}

	// ---------------------------------------------------------
	// Kafka brokers and authentication
	// ---------------------------------------------------------

	if len(c.Kafka.Brokers) == 0 {
		return errors.New("at least one Kafka broker is required")
	}

	for i, broker := range c.Kafka.Brokers {
		broker = strings.TrimSpace(broker)

		if broker == "" {
			return fmt.Errorf("kafka.brokers[%d] cannot be empty", i)
		}

		host, port, err := net.SplitHostPort(broker)
		if err != nil {
			return fmt.Errorf(
				"kafka.brokers[%d] must be host:port: %w",
				i,
				err,
			)
		}

		if strings.TrimSpace(host) == "" || strings.TrimSpace(port) == "" {
			return fmt.Errorf(
				"kafka.brokers[%d] must contain a host and port",
				i,
			)
		}
	}

	switch c.Kafka.SASLMechanism {
	case "":
		if strings.TrimSpace(c.Kafka.Username) != "" ||
			strings.TrimSpace(c.Kafka.PasswordEnv) != "" {
			return errors.New(
				"Kafka credentials cannot be configured without a SASL mechanism",
			)
		}

	case "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512":
		if c.Kafka.SASLMechanism == "PLAIN" && !c.Kafka.TLS {
			return errors.New("Kafka SASL PLAIN requires TLS")
		}

	default:
		return fmt.Errorf(
			"unsupported Kafka SASL mechanism %q",
			c.Kafka.SASLMechanism,
		)
	}

	// ---------------------------------------------------------
	// Vault
	// ---------------------------------------------------------

	if c.Vault.SkipTLSVerify &&
		c.Environment != "development" {
		return errors.New(
			"vault.skip_tls_verify is permitted only in development",
		)
	}

	if c.Vault.Enabled {
		if strings.TrimSpace(c.Vault.Address) == "" {
			return errors.New("vault.address is required when Vault is enabled")
		}

		if strings.TrimSpace(c.Vault.KVV2Path) == "" {
			return errors.New("vault.kv_v2_path is required when Vault is enabled")
		}

		if strings.TrimSpace(c.Vault.TokenEnv) == "" {
			return errors.New("vault.token_env is required when Vault is enabled")
		}

		if err := c.requireHTTPSOutsideDevelopment(
			"vault.address",
			c.Vault.Address,
		); err != nil {
			return err
		}

		path := strings.TrimSpace(c.Vault.KVV2Path)

		if strings.HasPrefix(path, "secret/") ||
			strings.HasPrefix(path, "data/") {
			return errors.New(
				"vault.kv_v2_path must be relative to the secret KV v2 mount",
			)
		}

		if c.Kafka.SASLMechanism == "" {
			return errors.New(
				"Vault Kafka credentials require kafka.sasl_mechanism",
			)
		}

		if strings.TrimSpace(c.Vault.UsernameSecretKey) == "" ||
			strings.TrimSpace(c.Vault.PasswordSecretKey) == "" {
			return errors.New(
				"Vault Kafka username_secret_key and password_secret_key are required",
			)
		}

		if c.Vault.RequestTimeout <= 0 {
			return errors.New("vault.request_timeout must be positive")
		}
	} else if c.Kafka.SASLMechanism != "" {
		if strings.TrimSpace(c.Kafka.Username) == "" {
			return errors.New(
				"kafka.username is required when SASL is enabled and Vault is disabled",
			)
		}

		if strings.TrimSpace(c.Kafka.PasswordEnv) == "" {
			return errors.New(
				"kafka.password_env is required when SASL is enabled and Vault is disabled",
			)
		}
	}

	// ---------------------------------------------------------
	// Consumer identity and topics
	// ---------------------------------------------------------

	if strings.TrimSpace(c.Consumer.GroupID) == "" {
		return errors.New("consumer.group_id is required")
	}

	if strings.TrimSpace(c.Consumer.ClientID) == "" {
		return errors.New("consumer.client_id is required")
	}

	if len(c.Consumer.Topics) == 0 {
		return errors.New("consumer.topics must contain at least one topic")
	}

	inputTopics := make(map[string]struct{}, len(c.Consumer.Topics))

	for i, topic := range c.Consumer.Topics {
		topic = strings.TrimSpace(topic)

		if topic == "" {
			return fmt.Errorf("consumer.topics[%d] cannot be empty", i)
		}

		if _, exists := inputTopics[topic]; exists {
			return fmt.Errorf(
				"consumer.topics contains duplicate topic %q",
				topic,
			)
		}

		inputTopics[topic] = struct{}{}
	}

	// ---------------------------------------------------------
	// Consumer fetch configuration
	// ---------------------------------------------------------

	if c.Consumer.MinFetchBytes < 1 ||
		c.Consumer.MaxFetchBytes < c.Consumer.MinFetchBytes ||
		c.Consumer.MaxFetchPartitionBytes < c.Consumer.MinFetchBytes ||
		c.Consumer.MaxFetchPartitionBytes > c.Consumer.MaxFetchBytes {
		return errors.New("Kafka fetch byte limits are invalid")
	}

	if c.Consumer.MaxConcurrentFetches < 1 ||
		c.Consumer.MaxConcurrentFetches > 16 {
		return errors.New(
			"consumer.max_concurrent_fetches must be between 1 and 16",
		)
	}

	// ---------------------------------------------------------
	// Consumer timeouts and retry configuration
	// ---------------------------------------------------------

	if c.Consumer.SessionTimeout <= 0 ||
		c.Consumer.HeartbeatInterval <= 0 ||
		c.Consumer.RebalanceTimeout <= 0 ||
		c.Consumer.FetchMaxWait <= 0 {
		return errors.New("consumer timeouts must be positive")
	}

	if c.Consumer.HeartbeatInterval >= c.Consumer.SessionTimeout {
		return errors.New(
			"consumer.heartbeat_interval must be less than session_timeout",
		)
	}

	if c.Consumer.MaxAttempts < 1 ||
		c.Consumer.MaxAttempts > 10 {
		return errors.New(
			"consumer.max_attempts must be between 1 and 10",
		)
	}

	if c.Consumer.RetryInitialBackoff <= 0 ||
		c.Consumer.RetryMaxBackoff < c.Consumer.RetryInitialBackoff ||
		c.Consumer.RetryMaxBackoff > Duration(5*time.Minute) {
		return errors.New("consumer retry backoff values are invalid")
	}

	if c.Consumer.AttemptTimeout <= 0 {
		return errors.New("consumer.attempt_timeout must be positive")
	}

	// The attempt timeout also bounds DLQ delivery, and the Kafka client
	// (franz-go) rejects record delivery timeouts below one second.
	if c.Consumer.AttemptTimeout < Duration(time.Second) {
		return errors.New("consumer.attempt_timeout must be at least 1s")
	}

	switch c.Consumer.StartOffset {
	case "earliest", "latest":
	default:
		return errors.New(
			"consumer.start_offset must be earliest or latest",
		)
	}

	// ---------------------------------------------------------
	// DLQ
	// ---------------------------------------------------------

	dlqTopic := strings.TrimSpace(c.Consumer.DLQTopic)

	if !c.Consumer.DryRun {
		if dlqTopic == "" {
			return errors.New(
				"consumer.dlq_topic is required outside dry-run mode",
			)
		}
	}

	if dlqTopic != "" {
		if _, exists := inputTopics[dlqTopic]; exists {
			return errors.New(
				"consumer.dlq_topic must not be one of the input topics",
			)
		}
	}

	// ---------------------------------------------------------
	// Iceberg
	// ---------------------------------------------------------

	if c.Iceberg.Enabled {
		requiredFields := []struct {
			name  string
			value string
		}{
			{"catalog_uri", c.Iceberg.CatalogURI},
			{"catalog_name", c.Iceberg.CatalogName},
			{"warehouse", c.Iceberg.Warehouse},
			{"namespace", c.Iceberg.Namespace},
			{"table", c.Iceberg.Table},
			{"client_id", c.Iceberg.ClientID},
			{"client_secret_env", c.Iceberg.ClientSecret},
			{"s3_bucket", c.Iceberg.S3Bucket},
		}

		for _, field := range requiredFields {
			if strings.TrimSpace(field.value) == "" {
				return fmt.Errorf(
					"iceberg.%s is required when Iceberg is enabled",
					field.name,
				)
			}
		}

		// The catalog URI also hosts the default OAuth token endpoint, so it
		// carries the Polaris client secret and bearer tokens.
		if err := c.requireHTTPSOutsideDevelopment(
			"iceberg.catalog_uri",
			c.Iceberg.CatalogURI,
		); err != nil {
			return err
		}
	}

	// ---------------------------------------------------------
	// ClickHouse
	// ---------------------------------------------------------

	if c.ClickHouse.Enabled {
		if !c.Iceberg.Enabled {
			return errors.New(
				"clickhouse.enabled requires iceberg.enabled for dual-sink processing",
			)
		}

		requiredFields := []struct {
			name  string
			value string
		}{
			{"endpoint", c.ClickHouse.Endpoint},
			{"database", c.ClickHouse.Database},
			{"table", c.ClickHouse.Table},
			{"username", c.ClickHouse.Username},
			{"password_env", c.ClickHouse.PasswordEnv},
		}

		for _, field := range requiredFields {
			if strings.TrimSpace(field.value) == "" {
				return fmt.Errorf(
					"clickhouse.%s is required when ClickHouse is enabled",
					field.name,
				)
			}
		}

		if err := c.requireHTTPSOutsideDevelopment(
			"clickhouse.endpoint",
			c.ClickHouse.Endpoint,
		); err != nil {
			return err
		}

		if c.ClickHouse.RequestTimeout <= 0 {
			return errors.New(
				"clickhouse.request_timeout must be positive",
			)
		}

		// A ClickHouse request runs inside a processing attempt; a request
		// timeout longer than the attempt timeout could never take effect.
		if c.ClickHouse.RequestTimeout > c.Consumer.AttemptTimeout {
			return errors.New(
				"clickhouse.request_timeout must not exceed consumer.attempt_timeout",
			)
		}

		if c.ClickHouse.MaxBatchRows < 1 ||
			c.ClickHouse.MaxBatchRows > 100000 {
			return errors.New(
				"clickhouse.max_batch_rows must be between 1 and 100000",
			)
		}
	}

	// ---------------------------------------------------------
	// Processing mode
	// ---------------------------------------------------------

	if c.Consumer.DryRun &&
		(c.Iceberg.Enabled || c.ClickHouse.Enabled) {
		return errors.New(
			"consumer.dry_run must be false when durable persistence is enabled",
		)
	}

	if !c.Consumer.DryRun &&
		!c.Iceberg.Enabled &&
		!c.ClickHouse.Enabled {
		return errors.New(
			"at least one durable sink must be enabled unless consumer.dry_run is true",
		)
	}

	// ---------------------------------------------------------
	// Logger
	// ---------------------------------------------------------

	switch strings.ToLower(strings.TrimSpace(c.Logger.Level)) {
	case "debug", "info", "warn", "error":
	default:
		return errors.New(
			"logger.level must be debug, info, warn, or error",
		)
	}

	switch strings.ToLower(strings.TrimSpace(c.Logger.Format)) {
	case "", "json", "text":
	default:
		return errors.New(
			"logger.format must be json or text",
		)
	}

	return nil
}

// requireHTTPSOutsideDevelopment rejects plain-HTTP endpoints for
// credential-bearing connections unless the environment is development,
// matching the development-only rule for vault.skip_tls_verify.
// The endpoint value is not included in errors.
func (c Config) requireHTTPSOutsideDevelopment(name, endpoint string) error {
	if c.Environment == "development" {
		return nil
	}

	parsed, err := url.Parse(strings.TrimSpace(endpoint))
	if err != nil || !strings.EqualFold(parsed.Scheme, "https") {
		return fmt.Errorf(
			"%s must use https outside development",
			name,
		)
	}

	return nil
}
