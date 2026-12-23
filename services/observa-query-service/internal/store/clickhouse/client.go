// Package clickhouse implements the query service's read access to the
// normalized event table over the ClickHouse HTTP interface.
//
// The processing consumer already writes through the HTTP interface with the
// standard library, so this package does the same instead of adding a
// second ClickHouse driver to the repository. Every statement:
//
//   - carries user-supplied values only as typed server-side parameters
//     ({name:Type} placeholders sent as param_name), never as SQL text;
//   - runs with readonly=2, a server-side execution deadline, and optional
//     memory and rows-read limits;
//   - is bounded by a per-instance concurrency limit and the caller's
//     context, and is cancelled server-side when the client disconnects.
package clickhouse

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
	"github.com/observa-platform/observa/services/observa-query-service/internal/platform/requestid"
)

const (
	// maxResponseBytes bounds one query response. Pages are limited to a
	// few hundred rows, so a larger response means oversized event payloads.
	maxResponseBytes = 32 << 20
	// maxErrorBodyBytes bounds how much of an error body is drained for
	// connection reuse. The body itself is never logged or returned.
	maxErrorBodyBytes = 64 << 10
	// deadlineGrace lets ClickHouse's own max_execution_time fire first,
	// which yields a clean TIMEOUT_EXCEEDED instead of a dropped connection.
	deadlineGrace = 500 * time.Millisecond
	// clickhouseTimeLayout is the parameter format for DateTime64(9).
	clickhouseTimeLayout = "2006-01-02 15:04:05.000000000"
)

var identifierPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Config configures the client.
type Config struct {
	Endpoint string
	Database string
	Table    string
	Username string
	Password string

	TLSCAFile             string
	TLSServerName         string
	TLSInsecureSkipVerify bool

	DialTimeout           time.Duration
	QueryTimeout          time.Duration
	MaxOpenConnections    int
	MaxIdleConnections    int
	IdleConnectionTimeout time.Duration

	MaxConcurrentQueries int
	QueueTimeout         time.Duration

	MaxMemoryUsageBytes int64
	MaxRowsToRead       int64
}

// Client is a pooled, concurrency-bounded ClickHouse HTTP client. One
// Client is shared by all requests of a service instance.
type Client struct {
	http      *http.Client
	transport *http.Transport
	endpoint  *url.URL
	table     string
	username  string
	password  string

	queryTimeout time.Duration
	queueTimeout time.Duration
	slots        chan struct{}
	settings     url.Values

	logger    *slog.Logger
	closeOnce sync.Once
}

// statement is one SELECT with its typed parameters.
type statement struct {
	op     string
	sql    string
	params map[string]string
	// unlimited skips the concurrency limit (readiness probes only).
	unlimited bool
}

// New builds the client and verifies that the configured table is readable.
func New(ctx context.Context, cfg Config, logger *slog.Logger) (*Client, error) {
	if logger == nil {
		logger = slog.Default()
	}
	endpoint, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
	if err != nil || endpoint.Host == "" || (endpoint.Scheme != "http" && endpoint.Scheme != "https") {
		return nil, errors.New("ClickHouse endpoint must be an absolute http or https URL")
	}
	if endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return nil, errors.New("ClickHouse endpoint must not contain credentials, query parameters, or a fragment")
	}
	if !identifierPattern.MatchString(cfg.Database) || !identifierPattern.MatchString(cfg.Table) {
		return nil, errors.New("ClickHouse database and table must be simple SQL identifiers")
	}
	if cfg.MaxOpenConnections < 1 || cfg.MaxIdleConnections < 1 || cfg.MaxConcurrentQueries < 1 {
		return nil, errors.New("ClickHouse connection and concurrency limits must be positive")
	}
	if cfg.QueryTimeout <= 0 || cfg.DialTimeout <= 0 || cfg.QueueTimeout < 0 {
		return nil, errors.New("ClickHouse timeouts must be positive")
	}

	tlsConfig, err := buildTLSConfig(endpoint, cfg)
	if err != nil {
		return nil, err
	}

	dialer := &net.Dialer{Timeout: cfg.DialTimeout, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		TLSClientConfig:       tlsConfig,
		TLSHandshakeTimeout:   cfg.DialTimeout,
		MaxConnsPerHost:       cfg.MaxOpenConnections,
		MaxIdleConns:          cfg.MaxIdleConnections,
		MaxIdleConnsPerHost:   cfg.MaxIdleConnections,
		IdleConnTimeout:       cfg.IdleConnectionTimeout,
		ExpectContinueTimeout: time.Second,
	}

	c := &Client{
		// No client-wide timeout: every request carries a context deadline.
		http:         &http.Client{Transport: transport},
		transport:    transport,
		endpoint:     endpoint,
		table:        cfg.Database + "." + cfg.Table,
		username:     cfg.Username,
		password:     cfg.Password,
		queryTimeout: cfg.QueryTimeout,
		queueTimeout: cfg.QueueTimeout,
		slots:        make(chan struct{}, cfg.MaxConcurrentQueries),
		settings:     querySettings(cfg),
		logger:       logger,
	}

	if err := c.Ready(ctx); err != nil {
		transport.CloseIdleConnections()
		return nil, fmt.Errorf("verify ClickHouse table %s: %w", c.table, err)
	}
	return c, nil
}

func buildTLSConfig(endpoint *url.URL, cfg Config) (*tls.Config, error) {
	if endpoint.Scheme != "https" {
		return nil, nil
	}
	tlsConfig := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ServerName:         cfg.TLSServerName,
		InsecureSkipVerify: cfg.TLSInsecureSkipVerify, //nolint:gosec // development-only, enforced by config validation
	}
	if cfg.TLSCAFile != "" {
		pem, err := os.ReadFile(cfg.TLSCAFile)
		if err != nil {
			return nil, fmt.Errorf("read ClickHouse CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("ClickHouse CA file contains no PEM certificates")
		}
		tlsConfig.RootCAs = pool
	}
	return tlsConfig, nil
}

// querySettings are the server-side settings sent with every statement.
func querySettings(cfg Config) url.Values {
	s := url.Values{}
	// readonly=2: reads only, but settings below may still be applied.
	s.Set("readonly", "2")
	s.Set("max_execution_time", strconv.FormatFloat(cfg.QueryTimeout.Seconds(), 'f', 3, 64))
	s.Set("timeout_overflow_mode", "throw")
	if cfg.MaxMemoryUsageBytes > 0 {
		s.Set("max_memory_usage", strconv.FormatInt(cfg.MaxMemoryUsageBytes, 10))
	}
	if cfg.MaxRowsToRead > 0 {
		s.Set("max_rows_to_read", strconv.FormatInt(cfg.MaxRowsToRead, 10))
		s.Set("read_overflow_mode", "throw")
	}
	// Buffer the result server-side so an exception raised mid-query is
	// reported as an HTTP error rather than a truncated 200 response.
	s.Set("wait_end_of_query", "1")
	s.Set("cancel_http_readonly_queries_on_client_close", "1")
	s.Set("date_time_output_format", "iso")
	s.Set("output_format_json_quote_64bit_integers", "0")
	return s
}

// Table returns the fully qualified table name.
func (c *Client) Table() string { return c.table }

// Ready verifies that the table is reachable and readable.
func (c *Client) Ready(ctx context.Context) error {
	_, err := query[struct{}](ctx, c, statement{
		op:        "readiness",
		sql:       "SELECT 1 FROM " + c.table + " LIMIT 0",
		unlimited: true,
	})
	return err
}

// Close releases pooled connections. It is safe to call more than once.
// In-flight queries must have finished (the HTTP server drains first).
func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	c.closeOnce.Do(func() { c.transport.CloseIdleConnections() })
	return nil
}

// QueryError describes a failed statement. Its message never contains the
// ClickHouse response body, which may echo SQL or data.
type QueryError struct {
	Op     string
	Kind   error
	Code   int // ClickHouse exception code, 0 if none
	Status int // HTTP status, 0 if no response
	Cause  error
}

func (e *QueryError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "ClickHouse %s: %v", e.Op, e.Kind)
	if e.Code != 0 {
		fmt.Fprintf(&b, " (exception code %d)", e.Code)
	}
	if e.Status != 0 {
		fmt.Fprintf(&b, " (HTTP %d)", e.Status)
	}
	if e.Cause != nil {
		fmt.Fprintf(&b, ": %v", e.Cause)
	}
	return b.String()
}

func (e *QueryError) Unwrap() []error {
	if e.Cause == nil {
		return []error{e.Kind}
	}
	return []error{e.Kind, e.Cause}
}

// errQueryFailed classifies failures that are neither the caller's fault
// nor an availability problem (for example an incompatible schema).
var errQueryFailed = errors.New("query failed")

// query runs st and decodes each JSONEachRow line into a T.
func query[T any](ctx context.Context, c *Client, st statement) (rows []T, err error) {
	if ctx == nil {
		return nil, errors.New("ClickHouse query context is nil")
	}

	started := time.Now()
	var queryErr *QueryError
	defer func() {
		c.logQuery(ctx, st.op, started, len(rows), queryErr)
	}()
	fail := func(kind error, code, status int, cause error) ([]T, error) {
		queryErr = &QueryError{Op: st.op, Kind: kind, Code: code, Status: status, Cause: cause}
		return nil, queryErr
	}

	if !st.unlimited {
		release, err := c.acquire(ctx)
		if err != nil {
			if errors.Is(err, domain.ErrOverloaded) {
				return fail(domain.ErrOverloaded, 0, 0, nil)
			}
			return fail(contextKind(err), 0, 0, err)
		}
		defer release()
	}

	queryCtx, cancel := context.WithTimeout(ctx, c.queryTimeout+deadlineGrace)
	defer cancel()

	request, err := c.newRequest(queryCtx, st)
	if err != nil {
		return fail(errQueryFailed, 0, 0, err)
	}

	response, err := c.http.Do(request)
	if err != nil {
		if ctxErr := queryCtx.Err(); ctxErr != nil {
			return fail(contextKind(ctxErr), 0, 0, ctxErr)
		}
		return fail(domain.ErrUnavailable, 0, 0, err)
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxErrorBodyBytes))
		code, _ := strconv.Atoi(response.Header.Get("X-ClickHouse-Exception-Code"))
		return fail(classify(response.StatusCode, code), code, response.StatusCode, nil)
	}

	rows, err = decodeRows[T](response.Body)
	if err != nil {
		if ctxErr := queryCtx.Err(); ctxErr != nil {
			return fail(contextKind(ctxErr), 0, http.StatusOK, ctxErr)
		}
		if errors.Is(err, errResponseTooLarge) {
			return fail(domain.ErrQueryTooBroad, 0, http.StatusOK, err)
		}
		return fail(errQueryFailed, 0, http.StatusOK, err)
	}
	return rows, nil
}

func (c *Client) newRequest(ctx context.Context, st statement) (*http.Request, error) {
	params := url.Values{}
	for k, v := range c.settings {
		params[k] = v
	}
	params.Set("log_comment", "observa-query-service:"+st.op)
	for name, value := range st.params {
		params.Set("param_"+name, escapeParameter(value))
	}

	target := *c.endpoint
	target.Path = strings.TrimRight(target.Path, "/") + "/"
	target.RawPath = ""
	target.RawQuery = params.Encode()

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(),
		strings.NewReader(st.sql+"\nFORMAT JSONEachRow"))
	if err != nil {
		return nil, fmt.Errorf("create ClickHouse request: %w", err)
	}
	request.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if c.username != "" {
		request.SetBasicAuth(c.username, c.password)
	}
	return request, nil
}

// parameterEscaper encodes a value in ClickHouse's "escaped" text format.
// The server parses every param_<name> value in that format, so a raw
// backslash sequence would be bound as a different value: the stored
// user_id `CORP\tsmith` would be looked up as "CORP<TAB>smith" and never
// match. The event contract permits any characters in context
// identifiers, so every value is escaped before it is sent.
var parameterEscaper = strings.NewReplacer(
	`\`, `\\`,
	"\t", `\t`,
	"\n", `\n`,
	"\r", `\r`,
	"\x00", `\0`,
	"\b", `\b`,
	"\f", `\f`,
)

func escapeParameter(value string) string { return parameterEscaper.Replace(value) }

// acquire takes a query slot, waiting at most queueTimeout.
func (c *Client) acquire(ctx context.Context) (func(), error) {
	release := func() { <-c.slots }
	select {
	case c.slots <- struct{}{}:
		return release, nil
	default:
	}
	if c.queueTimeout <= 0 {
		return nil, domain.ErrOverloaded
	}
	timer := time.NewTimer(c.queueTimeout)
	defer timer.Stop()
	select {
	case c.slots <- struct{}{}:
		return release, nil
	case <-timer.C:
		return nil, domain.ErrOverloaded
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func contextKind(err error) error {
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	return domain.ErrTimeout
}

// classify maps a ClickHouse error response to a domain error kind.
// See https://clickhouse.com/docs/interfaces/http#response-codes and the
// server's ErrorCodes list.
func classify(status, code int) error {
	switch code {
	case 159, // TIMEOUT_EXCEEDED
		160, // TOO_SLOW
		209: // SOCKET_TIMEOUT
		return domain.ErrTimeout
	case 158, // TOO_MANY_ROWS
		241, // MEMORY_LIMIT_EXCEEDED
		307, // TOO_MANY_BYTES
		396: // TOO_MANY_ROWS_OR_BYTES
		return domain.ErrQueryTooBroad
	case 202: // TOO_MANY_SIMULTANEOUS_QUERIES
		return domain.ErrOverloaded
	case 60, // UNKNOWN_TABLE
		81,  // UNKNOWN_DATABASE
		192, // UNKNOWN_USER
		193, // WRONG_PASSWORD
		194, // REQUIRED_PASSWORD
		210, // NETWORK_ERROR
		279, // ALL_CONNECTION_TRIES_FAILED
		497, // ACCESS_DENIED
		516: // AUTHENTICATION_FAILED
		return domain.ErrUnavailable
	}
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden,
		http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return domain.ErrUnavailable
	case http.StatusRequestTimeout:
		return domain.ErrTimeout
	case http.StatusTooManyRequests:
		return domain.ErrOverloaded
	}
	return errQueryFailed
}

var errResponseTooLarge = errors.New("ClickHouse response exceeds the size limit")

// decodeRows reads a bounded JSONEachRow body.
func decodeRows[T any](body io.Reader) ([]T, error) {
	limited := &io.LimitedReader{R: body, N: maxResponseBytes + 1}
	reader := bufio.NewReader(limited)

	var rows []T
	for {
		line, err := reader.ReadBytes('\n')
		if limited.N <= 0 {
			return nil, errResponseTooLarge
		}
		if trimmed := bytes.TrimSpace(line); len(trimmed) > 0 {
			var row T
			if decodeErr := json.Unmarshal(trimmed, &row); decodeErr != nil {
				return nil, fmt.Errorf("decode ClickHouse row %d: %w", len(rows)+1, decodeErr)
			}
			rows = append(rows, row)
		}
		if errors.Is(err, io.EOF) {
			return rows, nil
		}
		if err != nil {
			return nil, fmt.Errorf("read ClickHouse response: %w", err)
		}
	}
}

func (c *Client) logQuery(ctx context.Context, op string, started time.Time, rows int, qerr *QueryError) {
	attrs := []slog.Attr{
		slog.String("request_id", requestid.From(ctx)),
		slog.String("query_operation", op),
		slog.Float64("query_duration_ms", float64(time.Since(started).Microseconds())/1000),
	}
	if qerr == nil {
		attrs = append(attrs, slog.Int("rows", rows))
		c.logger.LogAttrs(ctx, slog.LevelInfo, "clickhouse query completed", attrs...)
		return
	}
	attrs = append(attrs, slog.String("error_class", errorClass(qerr.Kind)))
	if qerr.Code != 0 {
		attrs = append(attrs, slog.Int("clickhouse_exception_code", qerr.Code))
	}
	if qerr.Status != 0 {
		attrs = append(attrs, slog.Int("clickhouse_http_status", qerr.Status))
	}
	level := slog.LevelWarn
	if errors.Is(qerr.Kind, context.Canceled) {
		level = slog.LevelInfo
	}
	c.logger.LogAttrs(ctx, level, "clickhouse query failed", attrs...)
}

func errorClass(kind error) string {
	switch {
	case errors.Is(kind, context.Canceled):
		return "cancelled"
	case errors.Is(kind, domain.ErrTimeout):
		return "timeout"
	case errors.Is(kind, domain.ErrOverloaded):
		return "overloaded"
	case errors.Is(kind, domain.ErrQueryTooBroad):
		return "resource_limit"
	case errors.Is(kind, domain.ErrUnavailable):
		return "unavailable"
	default:
		return "query_failed"
	}
}

// formatTime renders t as a DateTime64(9, 'UTC') parameter value.
func formatTime(t time.Time) string { return t.UTC().Format(clickhouseTimeLayout) }
