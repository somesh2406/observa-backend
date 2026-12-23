package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

const minimalConfig = `{
  "environment": "development",
  "clickhouse": {"endpoint": "http://127.0.0.1:8123", "username": "observa"},
  "security": {"trusted_proxy_cidrs": ["127.0.0.1/32"]}
}`

func validConfig() Config {
	c := Defaults()
	c.Environment = "production"
	c.ClickHouse.Endpoint = "https://clickhouse.internal:8443"
	c.ClickHouse.Username = "observa_query"
	c.Security.TrustedProxyCIDRs = []string{"10.0.0.0/8"}
	return c
}

func TestLoadAppliesDefaults(t *testing.T) {
	cfg, err := Load(writeConfig(t, minimalConfig))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	d := Defaults()
	if cfg.Service != d.Service || cfg.HTTP.Address != d.HTTP.Address {
		t.Errorf("service/address defaults not applied: %q %q", cfg.Service, cfg.HTTP.Address)
	}
	if cfg.ClickHouse.Database != "observa" || cfg.ClickHouse.Table != "normalized_events" {
		t.Errorf("table defaults not applied: %s.%s", cfg.ClickHouse.Database, cfg.ClickHouse.Table)
	}
	if cfg.ClickHouse.PasswordEnv != "OBSERVA_CLICKHOUSE_PASSWORD" {
		t.Errorf("password_env default = %q", cfg.ClickHouse.PasswordEnv)
	}
	if cfg.Pagination.DefaultLimit != 50 || cfg.Pagination.MaxLimit != 200 {
		t.Errorf("pagination defaults = %+v", cfg.Pagination)
	}
	if cfg.Session.InactivityTimeout.D() != 30*time.Minute {
		t.Errorf("inactivity default = %s", cfg.Session.InactivityTimeout.D())
	}
	if cfg.Security.TenantHeader != "X-Observa-Tenant" {
		t.Errorf("tenant header default = %q", cfg.Security.TenantHeader)
	}
}

func TestLoadRepositoryLocalConfig(t *testing.T) {
	path := filepath.Join("..", "..", "..", "..", "configs", "observa-query-service.local.json")
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("local configuration must load: %v", err)
	}
	if !cfg.IsDevelopment() {
		t.Error("local configuration must be development")
	}
	if cfg.ClickHouse.TLS.InsecureSkipVerify {
		t.Error("local configuration must not disable TLS verification")
	}
	// The configuration names the variable holding the secret; a literal
	// password field would be rejected as unknown.
	if cfg.ClickHouse.PasswordEnv == "" {
		t.Error("local configuration must name the password environment variable")
	}
	withSecret := `{"environment":"development","clickhouse":{"password":"x"}}`
	if _, err := Load(writeConfig(t, withSecret)); err == nil || !strings.Contains(err.Error(), "password") {
		t.Errorf("a literal password must be rejected, err = %v", err)
	}
}

func TestLoadRejectsUnknownFieldsAndTrailingData(t *testing.T) {
	cases := map[string]string{
		"unknown field": `{"environment":"development","bogus":1}`,
		"trailing data": minimalConfig + `{}`,
		"bad duration":  `{"environment":"development","http":{"read_timeout":"soon"}}`,
		"not json":      `environment: development`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Load(writeConfig(t, body)); err == nil {
				t.Fatal("expected error")
			}
		})
	}
	if _, err := Load(""); err == nil {
		t.Error("empty path must be rejected")
	}
	if _, err := Load(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Error("missing file must be rejected")
	}
}

func TestValidConfigPasses(t *testing.T) {
	if err := validConfig().Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestValidateRejectsInvalidSettings(t *testing.T) {
	cases := map[string]func(*Config){
		"missing environment":        func(c *Config) { c.Environment = "" },
		"bad address":                func(c *Config) { c.HTTP.Address = "8082" },
		"zero timeout":               func(c *Config) { c.HTTP.ReadTimeout = 0 },
		"request >= write timeout":   func(c *Config) { c.HTTP.RequestTimeout = c.HTTP.WriteTimeout },
		"tiny header limit":          func(c *Config) { c.HTTP.MaxHeaderBytes = 100 },
		"endpoint not url":           func(c *Config) { c.ClickHouse.Endpoint = "clickhouse:8123" },
		"endpoint with credentials":  func(c *Config) { c.ClickHouse.Endpoint = "https://u:p@ch:8443" },
		"endpoint with query":        func(c *Config) { c.ClickHouse.Endpoint = "https://ch:8443/?user=x" },
		"plain http in production":   func(c *Config) { c.ClickHouse.Endpoint = "http://ch:8123" },
		"insecure tls in production": func(c *Config) { c.ClickHouse.TLS.InsecureSkipVerify = true },
		"tls settings with http": func(c *Config) {
			c.Environment = "development"
			c.ClickHouse.Endpoint = "http://ch:8123"
			c.ClickHouse.TLS.ServerName = "ch"
		},
		"table injection":              func(c *Config) { c.ClickHouse.Table = "events; DROP TABLE x" },
		"missing username":             func(c *Config) { c.ClickHouse.Username = "" },
		"missing password env":         func(c *Config) { c.ClickHouse.PasswordEnv = "" },
		"zero connections":             func(c *Config) { c.ClickHouse.MaxOpenConnections = 0 },
		"idle above open":              func(c *Config) { c.ClickHouse.MaxIdleConnections = c.ClickHouse.MaxOpenConnections + 1 },
		"concurrency above pool":       func(c *Config) { c.ClickHouse.MaxConcurrentQueries = c.ClickHouse.MaxOpenConnections + 1 },
		"queue timeout too long":       func(c *Config) { c.ClickHouse.QueueTimeout = c.HTTP.RequestTimeout },
		"query timeout too long":       func(c *Config) { c.ClickHouse.QueryTimeout = c.HTTP.RequestTimeout + Duration(time.Second) },
		"negative memory limit":        func(c *Config) { c.ClickHouse.MaxMemoryUsageBytes = -1 },
		"default limit above max":      func(c *Config) { c.Pagination.DefaultLimit = c.Pagination.MaxLimit + 1 },
		"max limit too large":          func(c *Config) { c.Pagination.MaxLimit = 5000 },
		"default range above max":      func(c *Config) { c.Pagination.DefaultTimeRange = c.Pagination.MaxTimeRange + 1 },
		"max range too large":          func(c *Config) { c.Pagination.MaxTimeRange = Duration(400 * 24 * time.Hour) },
		"inactivity too long":          func(c *Config) { c.Session.InactivityTimeout = Duration(48 * time.Hour) },
		"bad tenant header":            func(c *Config) { c.Security.TenantHeader = "X Tenant" },
		"no trusted proxies":           func(c *Config) { c.Security.TrustedProxyCIDRs = nil },
		"malformed cidr":               func(c *Config) { c.Security.TrustedProxyCIDRs = []string{"10.0.0.0/33"} },
		"catch-all cidr in production": func(c *Config) { c.Security.TrustedProxyCIDRs = []string{"0.0.0.0/0"} },
		"bad log level":                func(c *Config) { c.Logger.Level = "verbose" },
		"bad log format":               func(c *Config) { c.Logger.Format = "xml" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			c := validConfig()
			mutate(&c)
			if err := c.Validate(); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestDevelopmentRelaxations(t *testing.T) {
	c := validConfig()
	c.Environment = "development"
	c.ClickHouse.Endpoint = "http://127.0.0.1:8123"
	c.Security.TrustedProxyCIDRs = []string{"0.0.0.0/0"}
	if err := c.Validate(); err != nil {
		t.Fatalf("development may use http and a catch-all proxy network: %v", err)
	}
}

func TestEnvironmentOverrides(t *testing.T) {
	env := map[string]string{
		"OBSERVA_ENVIRONMENT":                             "staging",
		"OBSERVA_QUERY_HTTP_ADDRESS":                      "0.0.0.0:9000",
		"OBSERVA_QUERY_CLICKHOUSE_ENDPOINT":               "https://ch:8443",
		"OBSERVA_QUERY_CLICKHOUSE_USERNAME":               "reader",
		"OBSERVA_QUERY_TRUSTED_PROXY_CIDRS":               "10.1.0.0/16, 10.2.0.0/16",
		"OBSERVA_QUERY_CLICKHOUSE_QUERY_TIMEOUT":          "4s",
		"OBSERVA_QUERY_CLICKHOUSE_MAX_CONCURRENT_QUERIES": "3",
	}
	c := Defaults()
	if err := applyEnv(&c, func(k string) (string, bool) { v, ok := env[k]; return v, ok }); err != nil {
		t.Fatal(err)
	}
	if c.Environment != "staging" || c.HTTP.Address != "0.0.0.0:9000" || c.ClickHouse.Username != "reader" {
		t.Errorf("string overrides not applied: %+v", c)
	}
	if got := c.Security.TrustedProxyCIDRs; len(got) != 2 || got[1] != "10.2.0.0/16" {
		t.Errorf("cidr override = %v", got)
	}
	if c.ClickHouse.QueryTimeout.D() != 4*time.Second || c.ClickHouse.MaxConcurrentQueries != 3 {
		t.Errorf("numeric overrides not applied")
	}

	bad := func(k, v string) func(string) (string, bool) {
		return func(key string) (string, bool) {
			if key == k {
				return v, true
			}
			return "", false
		}
	}
	if err := applyEnv(&c, bad("OBSERVA_QUERY_CLICKHOUSE_QUERY_TIMEOUT", "fast")); err == nil {
		t.Error("invalid duration override must fail")
	}
	if err := applyEnv(&c, bad("OBSERVA_QUERY_CLICKHOUSE_MAX_CONCURRENT_QUERIES", "many")); err == nil {
		t.Error("invalid integer override must fail")
	}
}

func TestDurationJSON(t *testing.T) {
	var d Duration
	if err := json.Unmarshal([]byte(`"1m30s"`), &d); err != nil || d.D() != 90*time.Second {
		t.Fatalf("got %v, %v", d.D(), err)
	}
	if err := json.Unmarshal([]byte(`90`), &d); err == nil {
		t.Error("numeric duration must be rejected")
	}
}

func TestDevelopmentTenantMode(t *testing.T) {
	c := validConfig()
	c.Environment = "development"
	c.Development = DevelopmentConfig{AllowUnauthenticated: true, TenantID: "tenant-local-test"}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if c.DevelopmentTenant() != "tenant-local-test" {
		t.Errorf("DevelopmentTenant = %q", c.DevelopmentTenant())
	}

	prod := c
	prod.Environment = "production"
	prod.ClickHouse.Endpoint = "https://ch:8443"
	if err := prod.Validate(); err == nil {
		t.Error("unauthenticated mode must be rejected outside development")
	}
	if prod.DevelopmentTenant() != "" {
		t.Error("no development tenant may be used outside development")
	}

	missing := c
	missing.Development.TenantID = " "
	if err := missing.Validate(); err == nil {
		t.Error("a valid development.tenant_id is required")
	}

	disabled := c
	disabled.Development.AllowUnauthenticated = false
	if disabled.DevelopmentTenant() != "" {
		t.Error("development tenant must be unused when the mode is disabled")
	}

	env := map[string]string{"OBSERVA_QUERY_DEVELOPMENT_ALLOW_UNAUTHENTICATED": "false", "OBSERVA_QUERY_DEVELOPMENT_TENANT_ID": "t2"}
	if err := applyEnv(&c, func(k string) (string, bool) { v, ok := env[k]; return v, ok }); err != nil {
		t.Fatal(err)
	}
	if c.Development.AllowUnauthenticated || c.Development.TenantID != "t2" {
		t.Errorf("development overrides not applied: %+v", c.Development)
	}
	bad := func(k string) (string, bool) {
		return "maybe", k == "OBSERVA_QUERY_DEVELOPMENT_ALLOW_UNAUTHENTICATED"
	}
	if err := applyEnv(&c, bad); err == nil {
		t.Error("invalid boolean override must fail")
	}
}
