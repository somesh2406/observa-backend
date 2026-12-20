package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"os"
	"strings"

	"github.com/observa-platform/observa/services/observa-query-service/internal/config"
	"github.com/observa-platform/observa/services/observa-query-service/internal/handler"
	"github.com/observa-platform/observa/services/observa-query-service/internal/platform/logger"
	"github.com/observa-platform/observa/services/observa-query-service/internal/router"
	"github.com/observa-platform/observa/services/observa-query-service/internal/service"
	"github.com/observa-platform/observa/services/observa-query-service/internal/store/clickhouse"
)

// Build loads configuration and constructs every dependency. ClickHouse
// connectivity and table access are verified here, so a misconfigured
// instance fails at startup instead of on its first request.
func Build(configPath string) (*Application, error) {
	cfg, err := config.Load(configPath)
	if err != nil {
		return nil, fmt.Errorf("configuration error: %w", err)
	}

	log := logger.New(cfg.Logger, cfg.Service, cfg.Environment)
	log.Info("query service configuration loaded",
		"config_path", configPath,
		"http_address", cfg.HTTP.Address,
		"clickhouse_endpoint", cfg.ClickHouse.Endpoint,
		"clickhouse_table", cfg.ClickHouse.Database+"."+cfg.ClickHouse.Table,
		"tenant_header", cfg.Security.TenantHeader,
		"trusted_proxy_cidrs", cfg.Security.TrustedProxyCIDRs,
		"development_tenant_configured", cfg.DevelopmentTenant() != "",
	)
	if cfg.DevelopmentTenant() != "" {
		log.Warn("unauthenticated development mode: the tenant header is ignored and every request uses development.tenant_id")
	}

	password, ok := os.LookupEnv(cfg.ClickHouse.PasswordEnv)
	if !ok || strings.TrimSpace(password) == "" {
		return nil, fmt.Errorf("ClickHouse password is required in environment variable %q", cfg.ClickHouse.PasswordEnv)
	}

	trusted, err := cfg.TrustedPrefixes()
	if err != nil {
		return nil, fmt.Errorf("configuration error: %w", err)
	}

	startupCtx, cancel := context.WithTimeout(context.Background(), cfg.ClickHouse.DialTimeout.D()+cfg.ClickHouse.QueryTimeout.D())
	defer cancel()

	client, err := clickhouse.New(startupCtx, clickhouse.Config{
		Endpoint:              cfg.ClickHouse.Endpoint,
		Database:              cfg.ClickHouse.Database,
		Table:                 cfg.ClickHouse.Table,
		Username:              cfg.ClickHouse.Username,
		Password:              password,
		TLSCAFile:             cfg.ClickHouse.TLS.CAFile,
		TLSServerName:         cfg.ClickHouse.TLS.ServerName,
		TLSInsecureSkipVerify: cfg.ClickHouse.TLS.InsecureSkipVerify,
		DialTimeout:           cfg.ClickHouse.DialTimeout.D(),
		QueryTimeout:          cfg.ClickHouse.QueryTimeout.D(),
		MaxOpenConnections:    cfg.ClickHouse.MaxOpenConnections,
		MaxIdleConnections:    cfg.ClickHouse.MaxIdleConnections,
		IdleConnectionTimeout: cfg.ClickHouse.IdleConnectionTimeout.D(),
		MaxConcurrentQueries:  cfg.ClickHouse.MaxConcurrentQueries,
		QueueTimeout:          cfg.ClickHouse.QueueTimeout.D(),
		MaxMemoryUsageBytes:   cfg.ClickHouse.MaxMemoryUsageBytes,
		MaxRowsToRead:         cfg.ClickHouse.MaxRowsToRead,
	}, log)
	if err != nil {
		return nil, fmt.Errorf("ClickHouse initialization failed: %w", err)
	}

	return assemble(cfg, client, log, trusted), nil
}

func assemble(cfg config.Config, client *clickhouse.Client, log *slog.Logger, trusted []netip.Prefix) *Application {
	opts := service.Options{
		DefaultLimit:      cfg.Pagination.DefaultLimit,
		MaxLimit:          cfg.Pagination.MaxLimit,
		DefaultTimeRange:  cfg.Pagination.DefaultTimeRange.D(),
		MaxTimeRange:      cfg.Pagination.MaxTimeRange.D(),
		SessionInactivity: cfg.Session.InactivityTimeout.D(),
	}
	activities := clickhouse.NewActivityRepository(client)
	sessions := clickhouse.NewSessionRepository(client)
	actors := clickhouse.NewActorRepository(client)
	dashboard := clickhouse.NewDashboardRepository(client)

	api := handler.New(
		service.NewActorService(actors, sessions, activities, opts),
		service.NewSessionService(sessions, activities, opts),
		service.NewDashboardService(dashboard, opts),
		log,
	)

	root := router.New(router.Config{
		Logger:            log,
		RequestTimeout:    cfg.HTTP.RequestTimeout.D(),
		TenantHeader:      cfg.Security.TenantHeader,
		TrustedProxies:    trusted,
		DevelopmentTenant: cfg.DevelopmentTenant(),
	}, api, client)

	server := &http.Server{
		Addr:              cfg.HTTP.Address,
		Handler:           root,
		ReadHeaderTimeout: cfg.HTTP.ReadHeaderTimeout.D(),
		ReadTimeout:       cfg.HTTP.ReadTimeout.D(),
		WriteTimeout:      cfg.HTTP.WriteTimeout.D(),
		IdleTimeout:       cfg.HTTP.IdleTimeout.D(),
		MaxHeaderBytes:    cfg.HTTP.MaxHeaderBytes,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}

	return &Application{
		server:          server,
		logger:          log,
		shutdownTimeout: cfg.HTTP.ShutdownTimeout.D(),
		cleanup: func() error {
			if err := client.Close(); err != nil {
				return errors.Join(errors.New("close ClickHouse client"), err)
			}
			return nil
		},
	}
}
