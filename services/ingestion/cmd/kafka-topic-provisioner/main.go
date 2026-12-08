package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/observa-platform/observa/services/ingestion/internal/kafkatopics"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

const (
	startupTimeout = 90 * time.Second
	dialTimeout    = 5 * time.Second
	initialBackoff = 1 * time.Second
	maxBackoff     = 5 * time.Second
)

func main() {
	if err := run(); err != nil {
		slog.Error(
			"Kafka topic provisioning failed",
			"error",
			err,
		)
		os.Exit(1)
	}
}

func run() error {
	environment := strings.TrimSpace(
		os.Getenv("OBSERVA_ENVIRONMENT"),
	)

	if environment == "" {
		return fmt.Errorf("OBSERVA_ENVIRONMENT is required")
	}

	cataloguePath := strings.TrimSpace(
		os.Getenv("KAFKA_TOPIC_CATALOG"),
	)

	if cataloguePath == "" {
		return fmt.Errorf("KAFKA_TOPIC_CATALOG is required")
	}

	brokers, err := parseBrokers(
		os.Getenv("KAFKA_BROKERS"),
	)
	if err != nil {
		return err
	}

	desired, err := kafkatopics.LoadCatalogue(
		cataloguePath,
		environment,
	)
	if err != nil {
		return err
	}

	options := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("observa-topic-provisioner"),
		kgo.DialTimeout(dialTimeout),
	}

	if err := configureTLS(&options); err != nil {
		return err
	}

	if err := configureSASL(&options); err != nil {
		return err
	}

	client, err := kgo.NewClient(options...)
	if err != nil {
		return fmt.Errorf(
			"create Kafka admin client: %w",
			err,
		)
	}

	provisioner := kafkatopics.NewProvisioner(client)
	defer provisioner.Close()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		startupTimeout,
	)
	defer cancel()

	if err := waitForKafka(ctx, client); err != nil {
		return err
	}

	slog.Info(
		"starting topic reconciliation",
		"environment", environment,
		"topic_count", len(desired),
		"brokers", brokers,
	)

	if err := provisioner.Run(ctx, desired); err != nil {
		return err
	}

	slog.Info(
		"Kafka topic provisioning completed",
		"environment", environment,
		"topic_count", len(desired),
	)

	return nil
}

func parseBrokers(value string) ([]string, error) {
	value = strings.TrimSpace(value)

	if value == "" {
		return nil, fmt.Errorf("KAFKA_BROKERS is required")
	}

	parts := strings.Split(value, ",")
	brokers := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))

	for _, part := range parts {
		broker := strings.TrimSpace(part)

		if broker == "" {
			return nil, fmt.Errorf(
				"KAFKA_BROKERS contains an empty broker address",
			)
		}

		host, port, err := net.SplitHostPort(broker)
		if err != nil {
			return nil, fmt.Errorf(
				"invalid Kafka broker address %q: %w",
				broker,
				err,
			)
		}

		if host == "" {
			return nil, fmt.Errorf(
				"Kafka broker address %q has an empty host",
				broker,
			)
		}

		portNumber, err := strconv.ParseUint(port, 10, 16)
		if err != nil || portNumber == 0 {
			return nil, fmt.Errorf(
				"Kafka broker address %q has an invalid port",
				broker,
			)
		}

		if _, exists := seen[broker]; exists {
			return nil, fmt.Errorf(
				"duplicate Kafka broker address %q",
				broker,
			)
		}

		seen[broker] = struct{}{}
		brokers = append(brokers, broker)
	}

	return brokers, nil
}

func configureTLS(options *[]kgo.Opt) error {
	value := strings.TrimSpace(os.Getenv("KAFKA_TLS"))

	if value == "" {
		return nil
	}

	enabled, err := strconv.ParseBool(value)
	if err != nil {
		return fmt.Errorf(
			"invalid KAFKA_TLS value %q: %w",
			value,
			err,
		)
	}

	if !enabled {
		return nil
	}

	*options = append(
		*options,
		kgo.DialTLSConfig(&tls.Config{
			MinVersion: tls.VersionTLS12,
		}),
	)

	return nil
}

func configureSASL(options *[]kgo.Opt) error {
	mechanism := strings.ToUpper(
		strings.TrimSpace(os.Getenv("KAFKA_SASL_MECHANISM")),
	)

	username := os.Getenv("KAFKA_USERNAME")
	password := os.Getenv("KAFKA_PASSWORD")

	if mechanism == "" && username == "" && password == "" {
		return nil
	}

	if mechanism == "" ||
		strings.TrimSpace(username) == "" ||
		password == "" {
		return fmt.Errorf(
			"KAFKA_SASL_MECHANISM, KAFKA_USERNAME, and KAFKA_PASSWORD must all be configured",
		)
	}

	switch mechanism {
	case "PLAIN":
		*options = append(
			*options,
			kgo.SASL(
				plain.Auth{
					User: username,
					Pass: password,
				}.AsMechanism(),
			),
		)

	case "SCRAM-SHA-256":
		*options = append(
			*options,
			kgo.SASL(
				scram.Auth{
					User: username,
					Pass: password,
				}.AsSha256Mechanism(),
			),
		)

	case "SCRAM-SHA-512":
		*options = append(
			*options,
			kgo.SASL(
				scram.Auth{
					User: username,
					Pass: password,
				}.AsSha512Mechanism(),
			),
		)

	default:
		return fmt.Errorf(
			"unsupported KAFKA_SASL_MECHANISM %q",
			mechanism,
		)
	}

	return nil
}

func waitForKafka(
	ctx context.Context,
	client *kgo.Client,
) error {
	delay := initialBackoff
	var lastErr error

	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf(
				"Kafka did not become available: %w (last error: %v)",
				err,
				lastErr,
			)
		}

		if err := client.Ping(ctx); err == nil {
			slog.Info("Kafka broker connectivity verified")
			return nil
		} else {
			lastErr = err

			slog.Warn(
				"Kafka is not ready; retrying",
				"error", err,
				"retry_in", delay,
			)
		}

		timer := time.NewTimer(delay)

		select {
		case <-ctx.Done():
			timer.Stop()

			return fmt.Errorf(
				"Kafka startup timeout: %w (last error: %v)",
				ctx.Err(),
				lastErr,
			)

		case <-timer.C:
		}

		delay *= 2

		if delay > maxBackoff {
			delay = maxBackoff
		}
	}
}
