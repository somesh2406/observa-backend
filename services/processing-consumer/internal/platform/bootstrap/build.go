package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/observa-platform/observa/services/processing-consumer/internal/clickhousestore"
	"github.com/observa-platform/observa/services/processing-consumer/internal/config"
	"github.com/observa-platform/observa/services/processing-consumer/internal/consumer"
	"github.com/observa-platform/observa/services/processing-consumer/internal/dlq"
	"github.com/observa-platform/observa/services/processing-consumer/internal/health"
	"github.com/observa-platform/observa/services/processing-consumer/internal/icebergstore"
	"github.com/observa-platform/observa/services/processing-consumer/internal/platform/logger"
	"github.com/observa-platform/observa/services/processing-consumer/internal/secrets"
)

const (
	defaultBuildTimeout = 2 * time.Minute
	buildCleanupTimeout = 15 * time.Second
)

type kafkaCredentials struct {
	username string
	password string
}

type cleanupStack struct {
	actions []func(context.Context) error
	once    sync.Once
	err     error
}

func (s *cleanupStack) add(action func(context.Context) error) {
	if action == nil {
		return
	}

	s.actions = append(s.actions, action)
}

func (s *cleanupStack) run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("cleanup context is required")
	}

	s.once.Do(func() {
		var cleanupErrors []error

		// Resources are released in reverse construction order.
		for i := len(s.actions) - 1; i >= 0; i-- {
			if err := s.actions[i](ctx); err != nil {
				cleanupErrors = append(
					cleanupErrors,
					fmt.Errorf("cleanup resource %d: %w", i, err),
				)
			}
		}

		s.err = errors.Join(cleanupErrors...)
	})

	return s.err
}

func rollbackBuild(
	stack *cleanupStack,
	cause error,
) (*Application, error) {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		buildCleanupTimeout,
	)
	defer cancel()

	if cleanupErr := stack.run(ctx); cleanupErr != nil {
		return nil, errors.Join(
			cause,
			fmt.Errorf("rollback partially built application: %w", cleanupErr),
		)
	}

	return nil, cause
}

func Build(configPath string) (*Application, error) {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		defaultBuildTimeout,
	)
	defer cancel()

	return BuildContext(ctx, configPath)
}

func BuildContext(
	ctx context.Context,
	configPath string,
) (*Application, error) {
	if ctx == nil {
		return nil, errors.New("build context is required")
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	cfg, err := config.Load(configPath)
	if err != nil {
		return nil, fmt.Errorf("load processing configuration: %w", err)
	}

	log := logger.New(cfg.Logger, cfg.Service)

	// Reject retry/timeout combinations that cannot be honoured, before
	// resolving credentials or constructing network resources.
	if err := validateProcessingBudget(cfg); err != nil {
		return nil, err
	}

	// Resolve credentials before constructing network resources.
	kafkaAuth, err := resolveKafkaCredentials(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("resolve Kafka credentials: %w", err)
	}

	var icebergSecret string
	if cfg.Iceberg.Enabled {
		icebergSecret, err = requiredEnvironmentSecret(
			cfg.Iceberg.ClientSecret,
			"Iceberg client secret",
		)
		if err != nil {
			return nil, err
		}
	}

	var clickhousePassword string
	if cfg.ClickHouse.Enabled {
		clickhousePassword, err = requiredEnvironmentSecret(
			cfg.ClickHouse.PasswordEnv,
			"ClickHouse password",
		)
		if err != nil {
			return nil, err
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	cleanup := &cleanupStack{}

	// 1. Construct Iceberg writer.
	var icebergWriter *icebergstore.Writer

	if cfg.Iceberg.Enabled {
		icebergWriter, err = icebergstore.NewWriter(
			ctx,
			icebergstore.Config{
				CatalogURI:   cfg.Iceberg.CatalogURI,
				CatalogName:  cfg.Iceberg.CatalogName,
				Warehouse:    cfg.Iceberg.Warehouse,
				Namespace:    cfg.Iceberg.Namespace,
				Table:        cfg.Iceberg.Table,
				ClientID:     cfg.Iceberg.ClientID,
				ClientSecret: icebergSecret,
				S3Bucket:     cfg.Iceberg.S3Bucket,
			},
		)
		if err != nil {
			if icebergWriter != nil {
				_ = icebergWriter.Close()
			}

			return rollbackBuild(
				cleanup,
				fmt.Errorf("initialize Iceberg writer: %w", err),
			)
		}

		if icebergWriter == nil {
			return rollbackBuild(
				cleanup,
				errors.New("Iceberg writer constructor returned nil without an error"),
			)
		}

		cleanup.add(func(context.Context) error {
			return icebergWriter.Close()
		})

		if err := ctx.Err(); err != nil {
			return rollbackBuild(
				cleanup,
				fmt.Errorf("build cancelled after Iceberg initialization: %w", err),
			)
		}
	}

	// 2. Construct ClickHouse writer.
	var clickhouseWriter *clickhousestore.Writer

	if cfg.ClickHouse.Enabled {
		clickhouseWriter, err = clickhousestore.NewWriter(
			ctx,
			clickhousestore.Config{
				Endpoint:       cfg.ClickHouse.Endpoint,
				Database:       cfg.ClickHouse.Database,
				Table:          cfg.ClickHouse.Table,
				Username:       cfg.ClickHouse.Username,
				Password:       clickhousePassword,
				RequestTimeout: time.Duration(cfg.ClickHouse.RequestTimeout),
				MaxBatchRows:   cfg.ClickHouse.MaxBatchRows,
			},
		)
		if err != nil {
			if clickhouseWriter != nil {
				_ = clickhouseWriter.Close()
			}

			return rollbackBuild(
				cleanup,
				fmt.Errorf("initialize ClickHouse writer: %w", err),
			)
		}

		if clickhouseWriter == nil {
			return rollbackBuild(
				cleanup,
				errors.New("ClickHouse writer constructor returned nil without an error"),
			)
		}

		cleanup.add(func(context.Context) error {
			return clickhouseWriter.Close()
		})

		if err := ctx.Err(); err != nil {
			return rollbackBuild(
				cleanup,
				fmt.Errorf("build cancelled after ClickHouse initialization: %w", err),
			)
		}
	}

	// 3. Select the processor from the configured durable sinks.
	var processor consumer.Processor

	switch {
	case cfg.ClickHouse.Enabled:
		processor, err = consumer.NewDualSinkProcessor(
			icebergWriter,
			clickhouseWriter,
		)

	case cfg.Iceberg.Enabled:
		processor, err = consumer.NewIcebergProcessor(
			icebergWriter,
		)

	default:
		processor = consumer.ContractValidator{}
	}

	if err != nil {
		return rollbackBuild(
			cleanup,
			fmt.Errorf("initialize event processor: %w", err),
		)
	}

	if processor == nil {
		return rollbackBuild(
			cleanup,
			errors.New("event processor constructor returned nil without an error"),
		)
	}

	// 4. Construct DLQ publisher outside dry-run mode.
	var dlqPublisher *dlq.KafkaPublisher

	if !cfg.Consumer.DryRun {
		dlqPublisher, err = dlq.NewKafkaPublisher(
			dlq.Options{
				Brokers:       cfg.Kafka.Brokers,
				Topic:         cfg.Consumer.DLQTopic,
				ClientID:      cfg.Consumer.ClientID + "-dlq",
				TLS:           cfg.Kafka.TLS,
				SASLMechanism: cfg.Kafka.SASLMechanism,
				Username:      kafkaAuth.username,
				Password:      kafkaAuth.password,

				// A DLQ publication is bounded like a processing attempt.
				DeliveryTimeout: time.Duration(cfg.Consumer.AttemptTimeout),
			},
		)
		if err != nil {
			if dlqPublisher != nil {
				cleanupCtx, cancel := context.WithTimeout(
					context.Background(),
					buildCleanupTimeout,
				)
				_ = dlqPublisher.Shutdown(cleanupCtx)
				cancel()
			}

			return rollbackBuild(
				cleanup,
				fmt.Errorf("initialize DLQ publisher: %w", err),
			)
		}

		if dlqPublisher == nil {
			return rollbackBuild(
				cleanup,
				errors.New("DLQ publisher constructor returned nil without an error"),
			)
		}

		cleanup.add(func(ctx context.Context) error {
			return dlqPublisher.Shutdown(ctx)
		})

		if err := ctx.Err(); err != nil {
			return rollbackBuild(
				cleanup,
				fmt.Errorf("build cancelled after DLQ initialization: %w", err),
			)
		}
	}

	// 5. Construct Kafka consumer.
	runner, err := consumer.NewWithDeadLetterPublisher(
		consumer.Options{
			Brokers:                cfg.Kafka.Brokers,
			GroupID:                cfg.Consumer.GroupID,
			Topics:                 cfg.Consumer.Topics,
			ClientID:               cfg.Consumer.ClientID,
			TLS:                    cfg.Kafka.TLS,
			SASLMechanism:          cfg.Kafka.SASLMechanism,
			Username:               kafkaAuth.username,
			Password:               kafkaAuth.password,
			MinFetchBytes:          cfg.Consumer.MinFetchBytes,
			MaxFetchBytes:          cfg.Consumer.MaxFetchBytes,
			MaxFetchPartitionBytes: cfg.Consumer.MaxFetchPartitionBytes,
			MaxConcurrentFetches:   cfg.Consumer.MaxConcurrentFetches,
			SessionTimeout:         time.Duration(cfg.Consumer.SessionTimeout),
			HeartbeatInterval:      time.Duration(cfg.Consumer.HeartbeatInterval),
			RebalanceTimeout:       time.Duration(cfg.Consumer.RebalanceTimeout),
			FetchMaxWait:           time.Duration(cfg.Consumer.FetchMaxWait),
			StartOffset:            cfg.Consumer.StartOffset,
			DryRun:                 cfg.Consumer.DryRun,
			MaxAttempts:            cfg.Consumer.MaxAttempts,
			RetryInitialBackoff:    time.Duration(cfg.Consumer.RetryInitialBackoff),
			RetryMaxBackoff:        time.Duration(cfg.Consumer.RetryMaxBackoff),
			AttemptTimeout:         time.Duration(cfg.Consumer.AttemptTimeout),
		},
		processor,
		dlqPublisher,
		log,
	)
	if err != nil {
		if runner != nil {
			runner.Stop()
			runner.Close()
		}

		return rollbackBuild(
			cleanup,
			fmt.Errorf("initialize Kafka consumer: %w", err),
		)
	}

	if runner == nil {
		return rollbackBuild(
			cleanup,
			errors.New("Kafka consumer constructor returned nil without an error"),
		)
	}

	if err := ctx.Err(); err != nil {
		runner.Stop()
		runner.Close()

		return rollbackBuild(
			cleanup,
			fmt.Errorf("build cancelled after consumer initialization: %w", err),
		)
	}

	// 6. Build readiness dependencies.
	readiness := &readinessChecker{}

	readiness.add("Kafka consumer", runner)

	if dlqPublisher != nil {
		readiness.add("DLQ publisher", dlqPublisher)
	}

	if icebergWriter != nil {
		readiness.add("Iceberg writer", icebergWriter)
	}

	if clickhouseWriter != nil {
		readiness.add("ClickHouse writer", clickhouseWriter)
	}

	// 7. Construct the health server and transfer ownership to Application.
	server := health.New(
		cfg.HTTP.Address,
		time.Duration(cfg.HTTP.ReadHeaderTimeout),
		readiness,
	)

	if server == nil {
		runner.Stop()
		runner.Close()

		return rollbackBuild(
			cleanup,
			errors.New("health server constructor returned nil"),
		)
	}

	log.Info(
		"processing consumer application built",
		"environment", cfg.Environment,
		"iceberg_enabled", cfg.Iceberg.Enabled,
		"clickhouse_enabled", cfg.ClickHouse.Enabled,
		"dry_run", cfg.Consumer.DryRun,
	)

	return &Application{
		server:          server,
		runner:          runner,
		logger:          log,
		shutdownTimeout: time.Duration(cfg.HTTP.ShutdownTimeout),
		cleanup:         cleanup.run,
	}, nil
}

// validateProcessingBudget checks that the worst-case time one unit of work
// can hold the poll loop fits within the Kafka rebalance timeout (records
// are processed while rebalances are blocked) and within the application
// shutdown timeout (graceful shutdown drains in-flight work).
//
// This is a necessary condition, not a bound on a whole poll: one poll can
// contain several batches and records.
func validateProcessingBudget(cfg config.Config) error {
	budget := consumer.RetryBudget(
		cfg.Consumer.MaxAttempts,
		time.Duration(cfg.Consumer.RetryInitialBackoff),
		time.Duration(cfg.Consumer.RetryMaxBackoff),
		time.Duration(cfg.Consumer.AttemptTimeout),
	)

	if rebalance := time.Duration(cfg.Consumer.RebalanceTimeout); budget > rebalance {
		return fmt.Errorf(
			"worst-case processing retry budget %s exceeds consumer.rebalance_timeout %s; "+
				"reduce consumer.max_attempts, consumer.attempt_timeout or retry backoff, "+
				"or increase consumer.rebalance_timeout",
			budget,
			rebalance,
		)
	}

	if shutdown := time.Duration(cfg.HTTP.ShutdownTimeout); budget > shutdown {
		return fmt.Errorf(
			"worst-case processing retry budget %s exceeds http.shutdown_timeout %s; "+
				"reduce consumer.max_attempts, consumer.attempt_timeout or retry backoff, "+
				"or increase http.shutdown_timeout",
			budget,
			shutdown,
		)
	}

	return nil
}

func resolveKafkaCredentials(
	ctx context.Context,
	cfg config.Config,
) (kafkaCredentials, error) {
	var credentials kafkaCredentials

	if ctx == nil {
		return credentials, errors.New("Kafka credential context is required")
	}

	if err := ctx.Err(); err != nil {
		return credentials, err
	}

	if cfg.Kafka.SASLMechanism == "" {
		return credentials, nil
	}

	if cfg.Vault.Enabled {
		token, err := requiredEnvironmentSecret(
			cfg.Vault.TokenEnv,
			"Vault token",
		)
		if err != nil {
			return credentials, err
		}

		vaultClient, err := secrets.NewVault(
			cfg.Vault.Address,
			token,
			cfg.Vault.SkipTLSVerify,
		)
		if err != nil {
			return credentials, fmt.Errorf(
				"initialize Vault client: %w",
				err,
			)
		}

		requestCtx, cancel := context.WithTimeout(
			ctx,
			time.Duration(cfg.Vault.RequestTimeout),
		)
		defer cancel()

		username, password, err := vaultClient.FetchKafkaCredentials(
			requestCtx,
			cfg.Vault.KVV2Path,
			cfg.Vault.UsernameSecretKey,
			cfg.Vault.PasswordSecretKey,
		)
		if err != nil {
			return credentials, fmt.Errorf(
				"retrieve Kafka credentials from Vault: %w",
				err,
			)
		}

		credentials.username = strings.TrimSpace(username)
		credentials.password = password

		if credentials.username == "" {
			return credentials, errors.New("Vault returned an empty Kafka username")
		}

		if strings.TrimSpace(credentials.password) == "" {
			return credentials, errors.New("Vault returned an empty Kafka password")
		}

		return credentials, nil
	}

	password, err := requiredEnvironmentSecret(
		cfg.Kafka.PasswordEnv,
		"Kafka password",
	)
	if err != nil {
		return credentials, err
	}

	credentials.username = strings.TrimSpace(cfg.Kafka.Username)
	credentials.password = password

	if credentials.username == "" {
		return credentials, errors.New("Kafka username is empty")
	}

	return credentials, nil
}

func requiredEnvironmentSecret(
	envName string,
	description string,
) (string, error) {
	envName = strings.TrimSpace(envName)
	if envName == "" {
		return "", fmt.Errorf(
			"%s environment variable is not configured",
			description,
		)
	}

	value, ok := os.LookupEnv(envName)
	if !ok || strings.TrimSpace(value) == "" {
		return "", fmt.Errorf(
			"%s environment variable %q is missing or empty",
			description,
			envName,
		)
	}

	// Preserve the original secret value. Do not trim passwords or tokens.
	return value, nil
}

type readyDependency interface {
	Ready(context.Context) error
}

type namedDependency struct {
	name string
	dep  readyDependency
}

type readinessChecker struct {
	dependencies []namedDependency
}

func (r *readinessChecker) add(
	name string,
	dependency readyDependency,
) {
	if dependency == nil {
		return
	}

	r.dependencies = append(
		r.dependencies,
		namedDependency{
			name: name,
			dep:  dependency,
		},
	)
}

func (r *readinessChecker) Ready(ctx context.Context) error {
	if ctx == nil {
		return errors.New("readiness context is required")
	}

	for _, dependency := range r.dependencies {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := dependency.dep.Ready(ctx); err != nil {
			return fmt.Errorf(
				"%s is not ready: %w",
				dependency.name,
				err,
			)
		}
	}

	return nil
}
