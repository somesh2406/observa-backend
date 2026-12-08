package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/observa-platform/observa/services/ingestion/internal/config"
	"github.com/observa-platform/observa/services/ingestion/internal/evidence"
	"github.com/observa-platform/observa/services/ingestion/internal/ingestion"
	logger "github.com/observa-platform/observa/services/ingestion/internal/platform"
	"github.com/observa-platform/observa/services/ingestion/internal/publisher"
	"github.com/observa-platform/observa/services/ingestion/internal/ratelimit"
	"github.com/observa-platform/observa/services/ingestion/internal/secrets"
)

func Build(configPath string) (*Application, error) {
	cfg, err := config.Load(configPath)
	if err != nil {
		return nil, fmt.Errorf("configuration error: %w", err)
	}

	log := logger.New(cfg.Logger, cfg.Service)

	log.Info("ingestion configuration loaded",
		"config_path", configPath,
		"allow_unauthenticated", cfg.Development.AllowUnauthenticated,
		"tenant_id_configured", strings.TrimSpace(cfg.Development.TenantID) != "",
		"source_id_configured", strings.TrimSpace(cfg.Development.SourceID) != "",
	)

	// Keep secret material outside the general configuration model.
	var kafkaUsername, kafkaPassword string
	if cfg.Vault.Enabled {
		token := strings.TrimSpace(os.Getenv(cfg.Vault.TokenEnv))

		if token == "" {
			return nil, fmt.Errorf("Vault token is required in environment variable %q", cfg.Vault.TokenEnv)
		}

		vaultClient, err := secrets.NewVault(cfg.Vault.Address, token, cfg.Vault.SkipTLSVerify)
		if err != nil {
			return nil, fmt.Errorf("vault init failed: %w", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), cfg.Vault.RequestTimeout)
		defer cancel()

		user, pwd, err := vaultClient.FetchKafkaCredentials(
			ctx,
			cfg.Vault.KVV2Path,
			cfg.Kafka.UsernameSecretKey,
			cfg.Kafka.PasswordSecretKey,
		)
		if err != nil {
			return nil, fmt.Errorf("secret retrieval failed: %w", err)
		}

		kafkaUsername, kafkaPassword = user, pwd
	}

	kafkaOpts := publisher.Options{
		Brokers:         cfg.Kafka.Brokers,
		Topic:           cfg.Kafka.Topic,
		DeliveryTimeout: cfg.Kafka.DeliveryTimeout,
		SASLMechanism:   cfg.Kafka.SASLMechanism,
		Username:        kafkaUsername,
		Password:        kafkaPassword,
		TLS:             cfg.Kafka.TLS,
	}
	kafkaPub, err := publisher.NewKafka(kafkaOpts)
	if err != nil {
		return nil, fmt.Errorf("kafka init failed: %w", err)
	}

	router := chi.NewRouter()

	// 1. Chi Middleware
	router.Use(middleware.RequestID)
	router.Use(middleware.Recoverer) // Prevents application crashes from handler panics
	router.Use(middleware.Timeout(cfg.HTTP.ReadTimeout))

	// 2. Custom Security Middleware
	router.Use(securityHeaders)

	// 3. Register Domain Handlers. In authenticated mode, request identity is
	// derived from JWT claim headers set by Envoy; local local mode uses configured identity.
	ident := ingestion.Identity{TenantID: cfg.Development.TenantID, SourceID: cfg.Development.SourceID}

	username := ""
	if cfg.TenantRateLimit.RedisUsernameEnv != "" {
		username = os.Getenv(cfg.TenantRateLimit.RedisUsernameEnv)
	}

	password := ""
	if cfg.TenantRateLimit.RedisPasswordEnv != "" {
		password = os.Getenv(cfg.TenantRateLimit.RedisPasswordEnv)
	}

	tenantLimiter, err := ratelimit.NewRedisLimiter(ratelimit.RedisOptions{
		Address:     cfg.TenantRateLimit.RedisAddress,
		Username:    username,
		Password:    password,
		DB:          cfg.TenantRateLimit.RedisDB,
		Requests:    cfg.TenantRateLimit.Requests,
		Window:      cfg.TenantRateLimit.Window,
		DialTimeout: cfg.TenantRateLimit.DialTimeout,
		TLS:         cfg.TenantRateLimit.RedisTLS,
	})
	if err != nil {
		kafkaPub.Close()
		return nil, fmt.Errorf("tenant rate limiter init failed: %w", err)
	}

	handler := ingestion.NewHandler(kafkaPub, ident, cfg.Development.AllowUnauthenticated, tenantLimiter, cfg.HTTP.MaxBodyBytes, cfg.HTTP.PublishTimeout, log)

	var evidenceStore evidence.Store
	if cfg.EvidenceStorage.Enabled {
		accessKey := os.Getenv(cfg.EvidenceStorage.AccessKeyEnv)
		secretKey := os.Getenv(cfg.EvidenceStorage.SecretKeyEnv)
		evidenceStore, err = evidence.NewS3(evidence.Options{
			Endpoint:  cfg.EvidenceStorage.Endpoint,
			Region:    cfg.EvidenceStorage.Region,
			Bucket:    cfg.EvidenceStorage.Bucket,
			AccessKey: accessKey,
			SecretKey: secretKey,
			Timeout:   cfg.EvidenceStorage.RequestTimeout,
		})
		if err != nil {
			redisErr := tenantLimiter.Close()
			kafkaPub.Close()

			buildErr := fmt.Errorf("raw evidence storage init failed: %w", err)

			if redisErr != nil {
				return nil, errors.Join(
					buildErr,
					fmt.Errorf("cleanup tenant rate limiter: %w", redisErr),
				)
			}

			return nil, buildErr
		}
		handler.SetEvidenceStore(evidenceStore)
	} else {
		redisErr := tenantLimiter.Close()
		kafkaPub.Close()

		buildErr := fmt.Errorf(
			"evidence_storage.enabled must be true; ingestion cannot accept events without durable raw evidence",
		)

		if redisErr != nil {
			return nil, errors.Join(
				buildErr,
				fmt.Errorf("cleanup tenant rate limiter: %w", redisErr),
			)
		}

		return nil, buildErr
	}
	handler.Register(router)

	server := &http.Server{
		Addr:              cfg.HTTP.Address,
		Handler:           router, // Chi implements http.Handler
		ReadHeaderTimeout: cfg.HTTP.ReadHeaderTimeout,
		ReadTimeout:       cfg.HTTP.ReadTimeout,
		WriteTimeout:      cfg.HTTP.WriteTimeout,
		IdleTimeout:       cfg.HTTP.IdleTimeout,
	}

	return &Application{
		server:          server,
		logger:          log,
		shutdownTimeout: cfg.HTTP.ShutdownTimeout,
		cleanup: func() error {
			// Close dependencies in reverse order of construction.
			evidenceStore.Close()

			redisErr := tenantLimiter.Close()

			kafkaPub.Close()

			if redisErr != nil {
				return fmt.Errorf("close tenant rate limiter: %w", redisErr)
			}

			return nil
		},
	}, nil
}

// Chi middleware uses the exact same signature as standard net/http middleware
func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")

		if r.URL.Path == "/v1/events" {
			w.Header().Set("Vary", "Content-Type")
		}

		next.ServeHTTP(w, r)
	})
}
