// Package config loads and validates the query service configuration.
//
// The file format follows the processing-consumer convention: a single JSON
// document decoded strictly (unknown fields are rejected), followed by a
// small set of environment overrides and fail-fast validation. Secrets are
// never stored in the file; it names the environment variable that holds them.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

const environmentDevelopment = "development"

var identifierPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

type Config struct {
	Service     string            `json:"service"`
	Environment string            `json:"environment"`
	HTTP        HTTPConfig        `json:"http"`
	ClickHouse  ClickHouseConfig  `json:"clickhouse"`
	Pagination  PaginationConfig  `json:"pagination"`
	Session     SessionConfig     `json:"session"`
	Security    SecurityConfig    `json:"security"`
	Development DevelopmentConfig `json:"development"`
	Logger      LoggerConfig      `json:"logger"`
}

type HTTPConfig struct {
	Address           string   `json:"address"`
	ReadHeaderTimeout Duration `json:"read_header_timeout"`
	ReadTimeout       Duration `json:"read_timeout"`
	WriteTimeout      Duration `json:"write_timeout"`
	IdleTimeout       Duration `json:"idle_timeout"`
	ShutdownTimeout   Duration `json:"shutdown_timeout"`
	// RequestTimeout bounds the handling of one API request, including
	// waiting for a query slot and every ClickHouse query it issues.
	RequestTimeout Duration `json:"request_timeout"`
	MaxHeaderBytes int      `json:"max_header_bytes"`
}

type ClickHouseConfig struct {
	Endpoint    string    `json:"endpoint"`
	Database    string    `json:"database"`
	Table       string    `json:"table"`
	Username    string    `json:"username"`
	PasswordEnv string    `json:"password_env"`
	TLS         TLSConfig `json:"tls"`

	DialTimeout           Duration `json:"dial_timeout"`
	QueryTimeout          Duration `json:"query_timeout"`
	MaxOpenConnections    int      `json:"max_open_connections"`
	MaxIdleConnections    int      `json:"max_idle_connections"`
	IdleConnectionTimeout Duration `json:"idle_connection_timeout"`

	// MaxConcurrentQueries bounds in-flight queries per service instance.
	// QueueTimeout is how long a request may wait for a free slot before
	// it is rejected with 429.
	MaxConcurrentQueries int      `json:"max_concurrent_queries"`
	QueueTimeout         Duration `json:"queue_timeout"`

	// Per-query server-side limits. Zero disables the limit.
	MaxMemoryUsageBytes int64 `json:"max_memory_usage_bytes"`
	MaxRowsToRead       int64 `json:"max_rows_to_read"`
}

type TLSConfig struct {
	CAFile             string `json:"ca_file"`
	ServerName         string `json:"server_name"`
	InsecureSkipVerify bool   `json:"insecure_skip_verify"`
}

type PaginationConfig struct {
	DefaultLimit int `json:"default_limit"`
	MaxLimit     int `json:"max_limit"`
	// DefaultTimeRange is applied to the actor and session listing endpoints
	// when the caller gives no lower bound. MaxTimeRange caps every
	// caller-supplied window on those endpoints.
	DefaultTimeRange Duration `json:"default_time_range"`
	MaxTimeRange     Duration `json:"max_time_range"`
}

type SessionConfig struct {
	// InactivityTimeout defines session status: a session is "active" when
	// its latest event is newer than now minus this timeout, else "inactive".
	// The event contract has no session-end event, so this is the only
	// status derivable from stored data.
	InactivityTimeout Duration `json:"inactivity_timeout"`
}

type SecurityConfig struct {
	// TenantHeader carries the tenant identity set by the gateway from a
	// validated JWT claim (see deploy/gateway/security-policy.yaml.tmpl).
	TenantHeader string `json:"tenant_header"`
	// TrustedProxyCIDRs lists the peer networks allowed to assert tenant
	// identity. Requests from any other peer are rejected.
	TrustedProxyCIDRs []string `json:"trusted_proxy_cidrs"`
}

// DevelopmentConfig mirrors the ingestion service's local mode. With JWT
// validation disabled at the gateway there is no verified tenant identity,
// so local development may use one fixed tenant from this file. It is
// permitted only when environment=development; the tenant header is then
// ignored and every request is scoped to TenantID.
type DevelopmentConfig struct {
	AllowUnauthenticated bool   `json:"allow_unauthenticated"`
	TenantID             string `json:"tenant_id"`
}

type LoggerConfig struct {
	Level     string `json:"level"`
	Format    string `json:"format"`
	AddSource bool   `json:"add_source"`
}

// Duration decodes JSON strings such as "5s" or "720h".
type Duration time.Duration

func (d *Duration) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("duration must be a string: %w", err)
	}
	parsed, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// D returns the value as a time.Duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

// Defaults returns the configuration used for every field the file omits.
func Defaults() Config {
	return Config{
		Service: "observa-query-service",
		HTTP: HTTPConfig{
			Address:           "127.0.0.1:8082",
			ReadHeaderTimeout: Duration(5 * time.Second),
			ReadTimeout:       Duration(10 * time.Second),
			WriteTimeout:      Duration(20 * time.Second),
			IdleTimeout:       Duration(60 * time.Second),
			ShutdownTimeout:   Duration(20 * time.Second),
			RequestTimeout:    Duration(12 * time.Second),
			MaxHeaderBytes:    16 << 10,
		},
		ClickHouse: ClickHouseConfig{
			Database:              "observa",
			Table:                 "normalized_events",
			PasswordEnv:           "OBSERVA_CLICKHOUSE_PASSWORD",
			DialTimeout:           Duration(3 * time.Second),
			QueryTimeout:          Duration(10 * time.Second),
			MaxOpenConnections:    16,
			MaxIdleConnections:    8,
			IdleConnectionTimeout: Duration(90 * time.Second),
			MaxConcurrentQueries:  8,
			QueueTimeout:          Duration(1 * time.Second),
			MaxMemoryUsageBytes:   1 << 30,
			MaxRowsToRead:         0,
		},
		Pagination: PaginationConfig{
			DefaultLimit:     50,
			MaxLimit:         200,
			DefaultTimeRange: Duration(7 * 24 * time.Hour),
			MaxTimeRange:     Duration(31 * 24 * time.Hour),
		},
		Session: SessionConfig{
			InactivityTimeout: Duration(30 * time.Minute),
		},
		Security: SecurityConfig{
			TenantHeader: "X-Observa-Tenant",
		},
		Logger: LoggerConfig{
			Level:  "info",
			Format: "json",
		},
	}
}

// Load reads path, applies environment overrides, and validates the result.
func Load(path string) (Config, error) {
	cfg := Defaults()

	path = strings.TrimSpace(path)
	if path == "" {
		return cfg, errors.New("configuration path is required")
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("read query service config: %w", err)
	}

	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("decode query service config: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return cfg, errors.New("query service config must contain exactly one JSON value")
		}
		return cfg, fmt.Errorf("decode trailing query service config data: %w", err)
	}

	if err := applyEnv(&cfg, os.LookupEnv); err != nil {
		return cfg, err
	}
	if err := cfg.Validate(); err != nil {
		return cfg, fmt.Errorf("validate query service config: %w", err)
	}
	return cfg, nil
}

// applyEnv overrides the deployment-specific settings. Variable names use
// the OBSERVA_QUERY_ prefix, mirroring OBSERVA_PROCESSING_ in the consumer.
func applyEnv(c *Config, lookup func(string) (string, bool)) error {
	str := func(key string, target *string) {
		if v, ok := lookup(key); ok {
			*target = strings.TrimSpace(v)
		}
	}
	dur := func(key string, target *Duration) error {
		if v, ok := lookup(key); ok {
			d, err := time.ParseDuration(strings.TrimSpace(v))
			if err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
			*target = Duration(d)
		}
		return nil
	}
	boolean := func(key string, target *bool) error {
		if v, ok := lookup(key); ok {
			b, err := strconv.ParseBool(strings.TrimSpace(v))
			if err != nil {
				return fmt.Errorf("%s must be a boolean: %w", key, err)
			}
			*target = b
		}
		return nil
	}
	integer := func(key string, target *int) error {
		if v, ok := lookup(key); ok {
			n, err := strconv.Atoi(strings.TrimSpace(v))
			if err != nil {
				return fmt.Errorf("%s must be an integer: %w", key, err)
			}
			*target = n
		}
		return nil
	}

	str("OBSERVA_ENVIRONMENT", &c.Environment)
	str("OBSERVA_QUERY_HTTP_ADDRESS", &c.HTTP.Address)
	str("OBSERVA_QUERY_CLICKHOUSE_ENDPOINT", &c.ClickHouse.Endpoint)
	str("OBSERVA_QUERY_CLICKHOUSE_DATABASE", &c.ClickHouse.Database)
	str("OBSERVA_QUERY_CLICKHOUSE_TABLE", &c.ClickHouse.Table)
	str("OBSERVA_QUERY_CLICKHOUSE_USERNAME", &c.ClickHouse.Username)
	str("OBSERVA_QUERY_CLICKHOUSE_PASSWORD_ENV", &c.ClickHouse.PasswordEnv)
	str("OBSERVA_QUERY_CLICKHOUSE_TLS_CA_FILE", &c.ClickHouse.TLS.CAFile)
	str("OBSERVA_QUERY_CLICKHOUSE_TLS_SERVER_NAME", &c.ClickHouse.TLS.ServerName)
	str("OBSERVA_QUERY_DEVELOPMENT_TENANT_ID", &c.Development.TenantID)
	str("OBSERVA_QUERY_LOGGER_LEVEL", &c.Logger.Level)
	str("OBSERVA_QUERY_LOGGER_FORMAT", &c.Logger.Format)

	if v, ok := lookup("OBSERVA_QUERY_TRUSTED_PROXY_CIDRS"); ok {
		c.Security.TrustedProxyCIDRs = splitList(v)
	}

	if err := boolean("OBSERVA_QUERY_DEVELOPMENT_ALLOW_UNAUTHENTICATED", &c.Development.AllowUnauthenticated); err != nil {
		return err
	}
	if err := dur("OBSERVA_QUERY_CLICKHOUSE_QUERY_TIMEOUT", &c.ClickHouse.QueryTimeout); err != nil {
		return err
	}
	if err := dur("OBSERVA_QUERY_HTTP_REQUEST_TIMEOUT", &c.HTTP.RequestTimeout); err != nil {
		return err
	}
	if err := integer("OBSERVA_QUERY_CLICKHOUSE_MAX_CONCURRENT_QUERIES", &c.ClickHouse.MaxConcurrentQueries); err != nil {
		return err
	}
	if err := integer("OBSERVA_QUERY_CLICKHOUSE_MAX_OPEN_CONNECTIONS", &c.ClickHouse.MaxOpenConnections); err != nil {
		return err
	}
	return nil
}

func splitList(value string) []string {
	var out []string
	for _, part := range strings.Split(value, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

// DevelopmentTenant returns the fixed tenant of unauthenticated development
// mode, or "" when requests must carry a trusted tenant header.
func (c Config) DevelopmentTenant() string {
	if c.Development.AllowUnauthenticated && c.IsDevelopment() {
		return strings.TrimSpace(c.Development.TenantID)
	}
	return ""
}

// IsDevelopment reports whether development-only relaxations may apply.
func (c Config) IsDevelopment() bool { return c.Environment == environmentDevelopment }

// TrustedPrefixes parses the validated trusted proxy networks.
func (c Config) TrustedPrefixes() ([]netip.Prefix, error) {
	prefixes := make([]netip.Prefix, 0, len(c.Security.TrustedProxyCIDRs))
	for i, raw := range c.Security.TrustedProxyCIDRs {
		prefix, err := netip.ParsePrefix(strings.TrimSpace(raw))
		if err != nil {
			return nil, fmt.Errorf("security.trusted_proxy_cidrs[%d]: %w", i, err)
		}
		prefixes = append(prefixes, prefix.Masked())
	}
	return prefixes, nil
}

func (c Config) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if strings.TrimSpace(c.Service) == "" {
		add("service is required")
	}
	if strings.TrimSpace(c.Environment) == "" {
		add("environment is required")
	}

	// HTTP server.
	if _, port, err := net.SplitHostPort(c.HTTP.Address); err != nil || port == "" {
		add("http.address must be a host:port address")
	}
	for name, d := range map[string]Duration{
		"http.read_header_timeout":           c.HTTP.ReadHeaderTimeout,
		"http.read_timeout":                  c.HTTP.ReadTimeout,
		"http.write_timeout":                 c.HTTP.WriteTimeout,
		"http.idle_timeout":                  c.HTTP.IdleTimeout,
		"http.shutdown_timeout":              c.HTTP.ShutdownTimeout,
		"http.request_timeout":               c.HTTP.RequestTimeout,
		"clickhouse.dial_timeout":            c.ClickHouse.DialTimeout,
		"clickhouse.query_timeout":           c.ClickHouse.QueryTimeout,
		"clickhouse.idle_connection_timeout": c.ClickHouse.IdleConnectionTimeout,
		"pagination.default_time_range":      c.Pagination.DefaultTimeRange,
		"pagination.max_time_range":          c.Pagination.MaxTimeRange,
		"session.inactivity_timeout":         c.Session.InactivityTimeout,
	} {
		if d <= 0 {
			add("%s must be positive", name)
		}
	}
	if c.HTTP.RequestTimeout >= c.HTTP.WriteTimeout {
		add("http.request_timeout must be shorter than http.write_timeout so error responses can be written")
	}
	if c.HTTP.MaxHeaderBytes < 1<<10 || c.HTTP.MaxHeaderBytes > 1<<20 {
		add("http.max_header_bytes must be between 1 KiB and 1 MiB")
	}

	// ClickHouse.
	errs = append(errs, c.validateClickHouse()...)

	// Pagination and time windows.
	if c.Pagination.MaxLimit < 1 || c.Pagination.MaxLimit > 1000 {
		add("pagination.max_limit must be between 1 and 1000")
	}
	if c.Pagination.DefaultLimit < 1 || c.Pagination.DefaultLimit > c.Pagination.MaxLimit {
		add("pagination.default_limit must be between 1 and pagination.max_limit")
	}
	if c.Pagination.DefaultTimeRange > c.Pagination.MaxTimeRange {
		add("pagination.default_time_range must not exceed pagination.max_time_range")
	}
	if c.Pagination.MaxTimeRange.D() > 366*24*time.Hour {
		add("pagination.max_time_range must not exceed 366 days")
	}
	if c.Session.InactivityTimeout.D() > 24*time.Hour {
		add("session.inactivity_timeout must not exceed 24h")
	}

	// Security.
	errs = append(errs, c.validateSecurity()...)

	// Logger.
	switch strings.ToLower(strings.TrimSpace(c.Logger.Level)) {
	case "debug", "info", "warn", "error":
	default:
		add("logger.level must be one of debug, info, warn, error")
	}
	switch strings.ToLower(strings.TrimSpace(c.Logger.Format)) {
	case "json", "text":
	default:
		add("logger.format must be json or text")
	}

	return errors.Join(errs...)
}

func (c Config) validateClickHouse() []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	ch := c.ClickHouse

	endpoint, err := url.Parse(strings.TrimSpace(ch.Endpoint))
	switch {
	case err != nil || endpoint.Host == "" || (endpoint.Scheme != "http" && endpoint.Scheme != "https"):
		add("clickhouse.endpoint must be an absolute http or https URL")
	case endpoint.User != nil || endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "":
		add("clickhouse.endpoint must not contain credentials, query parameters, or a fragment")
	case endpoint.Scheme != "https" && !c.IsDevelopment():
		add("clickhouse.endpoint must use https outside development")
	}
	if endpoint != nil && endpoint.Scheme != "https" &&
		(ch.TLS.CAFile != "" || ch.TLS.ServerName != "" || ch.TLS.InsecureSkipVerify) {
		add("clickhouse.tls settings require an https endpoint")
	}
	if ch.TLS.InsecureSkipVerify && !c.IsDevelopment() {
		add("clickhouse.tls.insecure_skip_verify is permitted only in development")
	}
	if !identifierPattern.MatchString(ch.Database) || !identifierPattern.MatchString(ch.Table) {
		add("clickhouse.database and clickhouse.table must be simple SQL identifiers")
	}
	if strings.TrimSpace(ch.Username) == "" {
		add("clickhouse.username is required")
	}
	if strings.TrimSpace(ch.PasswordEnv) == "" {
		add("clickhouse.password_env must name the environment variable holding the password")
	}
	if ch.MaxOpenConnections < 1 || ch.MaxOpenConnections > 1024 {
		add("clickhouse.max_open_connections must be between 1 and 1024")
	}
	if ch.MaxIdleConnections < 1 || ch.MaxIdleConnections > ch.MaxOpenConnections {
		add("clickhouse.max_idle_connections must be between 1 and clickhouse.max_open_connections")
	}
	if ch.MaxConcurrentQueries < 1 || ch.MaxConcurrentQueries > ch.MaxOpenConnections {
		add("clickhouse.max_concurrent_queries must be between 1 and clickhouse.max_open_connections")
	}
	if ch.QueueTimeout < 0 || ch.QueueTimeout >= c.HTTP.RequestTimeout {
		add("clickhouse.queue_timeout must be non-negative and shorter than http.request_timeout")
	}
	if ch.QueryTimeout > c.HTTP.RequestTimeout {
		add("clickhouse.query_timeout must not exceed http.request_timeout")
	}
	if ch.MaxMemoryUsageBytes < 0 || ch.MaxRowsToRead < 0 {
		add("clickhouse.max_memory_usage_bytes and clickhouse.max_rows_to_read must not be negative")
	}
	return errs
}

func (c Config) validateSecurity() []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	header := strings.TrimSpace(c.Security.TenantHeader)
	if header == "" || http.CanonicalHeaderKey(header) == "" || strings.ContainsAny(header, " \t\r\n:") {
		add("security.tenant_header must be a valid HTTP header name")
	}

	if len(c.Security.TrustedProxyCIDRs) == 0 {
		add("security.trusted_proxy_cidrs must list at least one trusted gateway network")
	}
	prefixes, err := c.TrustedPrefixes()
	if err != nil {
		add("%v", err)
	}
	if c.Development.AllowUnauthenticated {
		if !c.IsDevelopment() {
			add("development.allow_unauthenticated may be enabled only when environment=development")
		}
		if !domain.ValidIdentifier(c.Development.TenantID) {
			add("development.tenant_id must be a valid tenant identifier when development.allow_unauthenticated is enabled")
		}
	}
	if !c.IsDevelopment() {
		for _, p := range prefixes {
			if p.Bits() == 0 {
				add("security.trusted_proxy_cidrs must not contain a catch-all network outside development")
			}
		}
	}
	return errs
}
