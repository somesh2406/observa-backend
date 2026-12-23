package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/viper"
)

type Config struct {
	Service         string                `mapstructure:"service"`
	Environment     string                `mapstructure:"environment"`
	HTTP            HTTPConfig            `mapstructure:"http"`
	Development     DevelopmentConfig     `mapstructure:"development"`
	Kafka           KafkaConfig           `mapstructure:"kafka"`
	Vault           VaultConfig           `mapstructure:"vault"`
	TenantRateLimit TenantRateLimitConfig `mapstructure:"tenant_rate_limit"`
	EvidenceStorage EvidenceStorageConfig `mapstructure:"evidence_storage"`
	Logger          LoggerConfig          `mapstructure:"logger"`
}

type HTTPConfig struct {
	Address           string        `mapstructure:"address"`
	ReadHeaderTimeout time.Duration `mapstructure:"read_header_timeout"`
	ReadTimeout       time.Duration `mapstructure:"read_timeout"`
	WriteTimeout      time.Duration `mapstructure:"write_timeout"`
	IdleTimeout       time.Duration `mapstructure:"idle_timeout"`
	ShutdownTimeout   time.Duration `mapstructure:"shutdown_timeout"`
	MaxBodyBytes      int64         `mapstructure:"max_body_bytes"`
	PublishTimeout    time.Duration `mapstructure:"publish_timeout"`
}

type DevelopmentConfig struct {
	AllowUnauthenticated bool `mapstructure:"allow_unauthenticated"`
	// AllowNonLoopbackBind lets unauthenticated development mode listen on a
	// non-loopback address. It exists for container deployments, where the
	// service must bind 0.0.0.0 to be reachable by the gateway and isolation
	// comes from the container network (no published port) instead of
	// loopback.
	AllowNonLoopbackBind bool   `mapstructure:"allow_non_loopback_bind"`
	TenantID             string `mapstructure:"tenant_id"`
	SourceID             string `mapstructure:"source_id"`
}

type KafkaConfig struct {
	Brokers           []string      `mapstructure:"brokers"`
	Topic             string        `mapstructure:"topic"`
	DeliveryTimeout   time.Duration `mapstructure:"delivery_timeout"`
	SASLMechanism     string        `mapstructure:"sasl_mechanism"`
	TLS               bool          `mapstructure:"tls"`
	UsernameSecretKey string        `mapstructure:"username_secret_key"`
	PasswordSecretKey string        `mapstructure:"password_secret_key"`
}

type VaultConfig struct {
	Enabled        bool          `mapstructure:"enabled"`
	Address        string        `mapstructure:"address"`
	KVV2Path       string        `mapstructure:"kv_v2_path"`
	TokenEnv       string        `mapstructure:"token_env"`
	RequestTimeout time.Duration `mapstructure:"request_timeout"`
	SkipTLSVerify  bool          `mapstructure:"skip_tls_verify"`
}

type TenantRateLimitConfig struct {
	Requests         int           `mapstructure:"requests"`
	Window           time.Duration `mapstructure:"window"`
	RedisAddress     string        `mapstructure:"redis_address"`
	RedisUsernameEnv string        `mapstructure:"redis_username_env"`
	RedisPasswordEnv string        `mapstructure:"redis_password_env"`
	RedisDB          int           `mapstructure:"redis_db"`
	RedisTLS         bool          `mapstructure:"redis_tls"`
	DialTimeout      time.Duration `mapstructure:"dial_timeout"`
}

type EvidenceStorageConfig struct {
	Enabled        bool          `mapstructure:"enabled"`
	Endpoint       string        `mapstructure:"endpoint"`
	Region         string        `mapstructure:"region"`
	Bucket         string        `mapstructure:"bucket"`
	AccessKeyEnv   string        `mapstructure:"access_key_env"`
	SecretKeyEnv   string        `mapstructure:"secret_key_env"`
	RequestTimeout time.Duration `mapstructure:"request_timeout"`
}

type LoggerConfig struct {
	Level     string `mapstructure:"level"`
	Format    string `mapstructure:"format"`
	AddSource bool   `mapstructure:"add_source"`
}

func Load(configPath string) (Config, error) {
	var cfg Config

	v := viper.New()

	v.SetEnvPrefix("OBSERVA")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.SetConfigType("json")

	setDefaults(v)

	if err := bindEnvironment(v); err != nil {
		return cfg, err
	}

	configPath = strings.TrimSpace(configPath)
	explicitConfig := configPath != ""

	if explicitConfig {
		v.SetConfigFile(configPath)
	} else {
		v.SetConfigName("ingestion.local")
		v.AddConfigPath("./configs")
	}

	if err := v.ReadInConfig(); err != nil {
		var notFound viper.ConfigFileNotFoundError

		// An explicitly requested file must exist.
		// Default discovery may fall back to environment and defaults.
		if explicitConfig || !errors.As(err, &notFound) {
			return cfg, fmt.Errorf(
				"read configuration file: %w",
				err,
			)
		}
	}

	if err := v.UnmarshalExact(&cfg); err != nil {
		return cfg, fmt.Errorf(
			"decode configuration: %w",
			err,
		)
	}

	if err := cfg.Validate(); err != nil {
		return cfg, fmt.Errorf(
			"validate configuration: %w",
			err,
		)
	}

	return cfg, nil
}

func bindEnvironment(v *viper.Viper) error {
	keys := []string{
		"service",
		"environment",

		"http.address",
		"http.read_header_timeout",
		"http.read_timeout",
		"http.write_timeout",
		"http.idle_timeout",
		"http.shutdown_timeout",
		"http.publish_timeout",
		"http.max_body_bytes",

		"development.allow_unauthenticated",
		"development.allow_non_loopback_bind",
		"development.tenant_id",
		"development.source_id",

		"kafka.brokers",
		"kafka.topic",
		"kafka.delivery_timeout",
		"kafka.sasl_mechanism",
		"kafka.tls",
		"kafka.username_secret_key",
		"kafka.password_secret_key",

		"vault.enabled",
		"vault.address",
		"vault.kv_v2_path",
		"vault.token_env",
		"vault.request_timeout",
		"vault.skip_tls_verify",

		"tenant_rate_limit.requests",
		"tenant_rate_limit.window",
		"tenant_rate_limit.redis_address",
		"tenant_rate_limit.redis_username_env",
		"tenant_rate_limit.redis_password_env",
		"tenant_rate_limit.redis_db",
		"tenant_rate_limit.redis_tls",
		"tenant_rate_limit.dial_timeout",

		"evidence_storage.enabled",
		"evidence_storage.endpoint",
		"evidence_storage.region",
		"evidence_storage.bucket",
		"evidence_storage.access_key_env",
		"evidence_storage.secret_key_env",
		"evidence_storage.request_timeout",

		"logger.level",
		"logger.format",
		"logger.add_source",
	}

	for _, key := range keys {
		if err := v.BindEnv(key); err != nil {
			return fmt.Errorf(
				"bind environment variable for %q: %w",
				key,
				err,
			)
		}
	}

	return nil
}

func setDefaults(v *viper.Viper) {
	// Service identity
	v.SetDefault("service", "Observa Ingestion Service")

	// HTTP server behaviour
	v.SetDefault("http.read_header_timeout", "5s")
	v.SetDefault("http.read_timeout", "15s")
	v.SetDefault("http.write_timeout", "15s")
	v.SetDefault("http.idle_timeout", "60s")
	v.SetDefault("http.shutdown_timeout", "15s")
	v.SetDefault("http.publish_timeout", "5s")
	v.SetDefault("http.max_body_bytes", int64(1<<20))

	// Kafka producer behaviour
	v.SetDefault("kafka.delivery_timeout", "5s")
	v.SetDefault("kafka.username_secret_key", "kafka_username")
	v.SetDefault("kafka.password_secret_key", "kafka_password")

	// Vault client behaviour
	v.SetDefault("vault.request_timeout", "3s")
	v.SetDefault("vault.token_env", "VAULT_TOKEN")

	// Redis connection behaviour
	v.SetDefault(
		"tenant_rate_limit.redis_username_env",
		"OBSERVA_TENANT_RATE_LIMIT_REDIS_USERNAME",
	)
	v.SetDefault(
		"tenant_rate_limit.redis_password_env",
		"OBSERVA_TENANT_RATE_LIMIT_REDIS_PASSWORD",
	)
	v.SetDefault("tenant_rate_limit.redis_db", 0)
	v.SetDefault("tenant_rate_limit.dial_timeout", "2s")

	// Evidence storage behaviour
	v.SetDefault(
		"evidence_storage.access_key_env",
		"OBSERVA_RUSTFS_ACCESS_KEY",
	)
	v.SetDefault(
		"evidence_storage.secret_key_env",
		"OBSERVA_RUSTFS_SECRET_KEY",
	)
	v.SetDefault("evidence_storage.request_timeout", "5s")

	// Logging
	v.SetDefault("logger.level", "info")
	v.SetDefault("logger.format", "json")
}

func (c Config) Validate() error {
	// Service identity and environment.
	if strings.TrimSpace(c.Service) == "" ||
		c.Service != strings.TrimSpace(c.Service) {
		return errors.New("service is required and must not contain surrounding whitespace")
	}

	if strings.TrimSpace(c.Environment) == "" ||
		c.Environment != strings.TrimSpace(c.Environment) {
		return errors.New("environment is required and must not contain surrounding whitespace")
	}

	// HTTP listener.
	if strings.TrimSpace(c.HTTP.Address) == "" ||
		c.HTTP.Address != strings.TrimSpace(c.HTTP.Address) {
		return errors.New("http.address is required and must not contain surrounding whitespace")
	}

	if err := validateHostPort(c.HTTP.Address, true); err != nil {
		return fmt.Errorf("http.address is invalid: %w", err)
	}

	// Unauthenticated development mode must be explicitly local.
	if c.Development.AllowUnauthenticated {
		if c.Environment != "development" {
			return errors.New(
				"development.allow_unauthenticated may be enabled only when environment=development",
			)
		}

		if strings.TrimSpace(c.Development.TenantID) == "" ||
			strings.TrimSpace(c.Development.SourceID) == "" {
			return errors.New(
				"development tenant_id and development.source_id are required when unauthenticated development mode is enabled",
			)
		}

		host, _, err := net.SplitHostPort(c.HTTP.Address)
		if err != nil {
			return fmt.Errorf("http.address is invalid: %w", err)
		}

		if !c.Development.AllowNonLoopbackBind && !isExplicitLoopbackIP(host) {
			return errors.New(
				"unauthenticated development mode must bind explicitly to 127.0.0.1 or ::1; " +
					"set development.allow_non_loopback_bind=true only for container deployments whose port is not published",
			)
		}
	}

	// HTTP limits and timeouts.
	if c.HTTP.MaxBodyBytes < 1 || c.HTTP.MaxBodyBytes > 16<<20 {
		return errors.New("http.max_body_bytes must be between 1 byte and 16 MiB")
	}

	if c.HTTP.ReadHeaderTimeout <= 0 ||
		c.HTTP.ReadTimeout <= 0 ||
		c.HTTP.WriteTimeout <= 0 ||
		c.HTTP.IdleTimeout <= 0 ||
		c.HTTP.ShutdownTimeout <= 0 ||
		c.HTTP.PublishTimeout <= 0 ||
		c.Kafka.DeliveryTimeout <= 0 ||
		c.Vault.RequestTimeout <= 0 ||
		c.TenantRateLimit.DialTimeout <= 0 ||
		c.EvidenceStorage.RequestTimeout <= 0 {
		return errors.New("all configured timeouts must be positive")
	}

	// Kafka brokers.
	if len(c.Kafka.Brokers) == 0 {
		return errors.New("at least one Kafka broker is required")
	}

	for i, broker := range c.Kafka.Brokers {
		if broker == "" || broker != strings.TrimSpace(broker) {
			return fmt.Errorf(
				"kafka.brokers[%d] must be a valid host:port address without surrounding whitespace",
				i,
			)
		}

		if err := validateHostPort(broker, false); err != nil {
			return fmt.Errorf(
				"kafka.brokers[%d] must be a valid host:port address: %w",
				i,
				err,
			)
		}
	}

	if !validKafkaTopicName(c.Kafka.Topic) {
		return errors.New(
			"kafka.topic must be a valid Kafka topic name (1-249 characters; letters, digits, '.', '_' and '-' only; '.' and '..' are forbidden)",
		)
	}

	// Kafka authentication.
	switch c.Kafka.SASLMechanism {
	case "", "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512":
	default:
		return fmt.Errorf(
			"unsupported Kafka SASL mechanism %q",
			c.Kafka.SASLMechanism,
		)
	}

	if c.Kafka.SASLMechanism == "PLAIN" && !c.Kafka.TLS {
		return errors.New("Kafka SASL PLAIN requires kafka.tls=true")
	}

	if c.Environment != "development" && !c.Kafka.TLS {
		return errors.New("kafka.tls must be enabled outside development")
	}

	// Vault.
	if c.Vault.SkipTLSVerify && c.Environment != "development" {
		return errors.New(
			"vault.skip_tls_verify is permitted only in development",
		)
	}

	if c.Vault.Enabled {
		if err := validateAbsoluteServiceURL(
			c.Vault.Address,
			"vault.address",
		); err != nil {
			return err
		}

		vaultURL, _ := url.Parse(c.Vault.Address)

		if c.Environment != "development" &&
			vaultURL.Scheme != "https" {
			return errors.New("vault.address must use HTTPS outside development")
		}

		if !validKVV2Path(c.Vault.KVV2Path) {
			return errors.New(
				"vault.kv_v2_path must be a clean relative path to the KV v2 mount (for example, observa/ingestion)",
			)
		}

		if !validEnvironmentVariableName(c.Vault.TokenEnv) {
			return errors.New(
				"vault.token_env must be a valid environment variable name",
			)
		}

		if c.Kafka.SASLMechanism == "" {
			return errors.New(
				"Vault is used to load Kafka SASL credentials; configure kafka.sasl_mechanism or disable Vault",
			)
		}

		if strings.TrimSpace(c.Kafka.UsernameSecretKey) == "" ||
			strings.TrimSpace(c.Kafka.PasswordSecretKey) == "" {
			return errors.New(
				"Kafka username_secret_key and password_secret_key are required when Vault is enabled",
			)
		}
	}

	if c.Kafka.SASLMechanism != "" && !c.Vault.Enabled {
		return errors.New(
			"Kafka SASL is configured but Vault is disabled; credentials must be loaded from Vault",
		)
	}

	// Redis tenant rate limiting.
	if err := validateHostPort(
		c.TenantRateLimit.RedisAddress,
		false,
	); err != nil {
		return fmt.Errorf(
			"tenant_rate_limit.redis_address must be a valid host:port address: %w",
			err,
		)
	}

	if c.TenantRateLimit.RedisDB < 0 {
		return errors.New("tenant_rate_limit.redis_db must not be negative")
	}

	if c.TenantRateLimit.Requests < 1 ||
		c.TenantRateLimit.Window <= 0 {
		return errors.New(
			"tenant_rate_limit.requests and tenant_rate_limit.window must be positive",
		)
	}

	if c.TenantRateLimit.Window.Milliseconds() < 1 {
		return errors.New(
			"tenant_rate_limit.window must be at least 1ms",
		)
	}

	if !validEnvironmentVariableName(c.TenantRateLimit.RedisUsernameEnv) ||
		!validEnvironmentVariableName(c.TenantRateLimit.RedisPasswordEnv) {
		return errors.New(
			"tenant_rate_limit Redis credential references must be a valid environment variable name",
		)
	}

	if c.Environment != "development" &&
		!c.TenantRateLimit.RedisTLS {
		return errors.New(
			"tenant_rate_limit.redis_tls must be enabled outside development",
		)
	}

	// Evidence storage is mandatory for ingestion.
	if !c.EvidenceStorage.Enabled {
		return errors.New("evidence_storage.enabled must be true")
	}

	if err := validateAbsoluteServiceURL(
		c.EvidenceStorage.Endpoint,
		"evidence_storage.endpoint",
	); err != nil {
		return err
	}

	evidenceURL, _ := url.Parse(c.EvidenceStorage.Endpoint)

	if evidenceURL.User != nil ||
		evidenceURL.RawQuery != "" ||
		evidenceURL.Fragment != "" {
		return errors.New(
			"evidence_storage.endpoint must not contain user information, query parameters, or a fragment",
		)
	}

	if c.Environment != "development" &&
		evidenceURL.Scheme != "https" {
		return errors.New(
			"evidence_storage.endpoint must use HTTPS outside development",
		)
	}

	if strings.TrimSpace(c.EvidenceStorage.Region) == "" ||
		strings.TrimSpace(c.EvidenceStorage.Bucket) == "" ||
		!validEnvironmentVariableName(c.EvidenceStorage.AccessKeyEnv) ||
		!validEnvironmentVariableName(c.EvidenceStorage.SecretKeyEnv) {
		return errors.New(
			"evidence_storage region, bucket, access_key_env, and secret_key_env are required; credential references must be valid environment variable names",
		)
	}

	// Logger.
	switch strings.ToLower(strings.TrimSpace(c.Logger.Level)) {
	case "debug", "info", "warn", "error":
	default:
		return errors.New("logger.level must be one of debug, info, warn, error")
	}

	switch strings.ToLower(strings.TrimSpace(c.Logger.Format)) {
	case "json", "text":
	default:
		return errors.New("logger.format must be json or text")
	}

	return nil
}

func validateHostPort(address string, allowEmptyHost bool) error {
	if address == "" || address != strings.TrimSpace(address) {
		return errors.New("address is empty or contains surrounding whitespace")
	}

	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}

	if host == "" && !allowEmptyHost {
		return errors.New("host is required")
	}

	if strings.ContainsAny(host, " \t\r\n") {
		return errors.New("host contains whitespace")
	}

	if port == "" {
		return errors.New("port is required")
	}

	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return errors.New("port must be a number between 1 and 65535")
	}

	return nil
}

func validKafkaTopicName(topic string) bool {
	if topic == "" ||
		topic != strings.TrimSpace(topic) ||
		len(topic) > 249 ||
		topic == "." ||
		topic == ".." {
		return false
	}

	for _, r := range topic {
		if (r >= 'a' && r <= 'z') ||
			(r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') ||
			r == '.' ||
			r == '_' ||
			r == '-' {
			continue
		}

		return false
	}

	return true
}

func validEnvironmentVariableName(name string) bool {
	if name == "" || name != strings.TrimSpace(name) {
		return false
	}

	for i, r := range name {
		if i == 0 {
			if !((r >= 'A' && r <= 'Z') ||
				(r >= 'a' && r <= 'z') ||
				r == '_') {
				return false
			}
			continue
		}

		if !((r >= 'A' && r <= 'Z') ||
			(r >= 'a' && r <= 'z') ||
			(r >= '0' && r <= '9') ||
			r == '_') {
			return false
		}
	}

	return true
}

func validKVV2Path(path string) bool {
	if path == "" ||
		path != strings.TrimSpace(path) ||
		strings.HasPrefix(path, "/") ||
		strings.HasSuffix(path, "/") ||
		strings.Contains(path, "\\") ||
		strings.Contains(path, "//") {
		return false
	}

	if strings.HasPrefix(path, "secret/") ||
		strings.Contains(path, "/data/") {
		return false
	}

	for _, segment := range strings.Split(path, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return false
		}
	}

	return true
}

func validateAbsoluteServiceURL(raw, field string) error {
	if raw == "" || raw != strings.TrimSpace(raw) {
		return fmt.Errorf(
			"%s must be an absolute http(s) URL",
			field,
		)
	}

	parsed, err := url.Parse(raw)

	if err != nil ||
		parsed == nil ||
		(parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.Host == "" ||
		parsed.Hostname() == "" ||
		parsed.User != nil ||
		parsed.Opaque != "" ||
		parsed.RawQuery != "" ||
		parsed.Fragment != "" {
		return fmt.Errorf(
			"%s must be an absolute http(s) URL without credentials, query parameters, or a fragment",
			field,
		)
	}

	if port := parsed.Port(); port != "" {
		portNumber, portErr := strconv.Atoi(port)

		if portErr != nil ||
			portNumber < 1 ||
			portNumber > 65535 {
			return fmt.Errorf(
				"%s must contain a valid port between 1 and 65535",
				field,
			)
		}
	}

	return nil
}

// isExplicitLoopbackIP is intentionally stricter than resolving the hostname
// "localhost": the unauthenticated local-mode guard only accepts literal loopback IPs.
func isExplicitLoopbackIP(host string) bool {
	ip := net.ParseIP(strings.TrimSpace(host))
	return ip != nil && ip.IsLoopback() && (ip.Equal(net.ParseIP("127.0.0.1")) || ip.Equal(net.ParseIP("::1")))
}
