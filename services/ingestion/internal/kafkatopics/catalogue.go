package kafkatopics

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

type Catalogue struct {
	APIVersion   string                       `yaml:"apiVersion"`
	Kind         string                       `yaml:"kind"`
	Defaults     TopicDefaults                `yaml:"defaults"`
	Environments map[string]EnvironmentConfig `yaml:"environments"`
}

type TopicDefaults struct {
	CleanupPolicy   string `yaml:"cleanupPolicy"`
	CompressionType string `yaml:"compressionType"`
	MaxMessageBytes int    `yaml:"maxMessageBytes"`
}

type EnvironmentConfig struct {
	ReplicationFactor int16         `yaml:"replicationFactor"`
	MinInsyncReplicas int16         `yaml:"minInsyncReplicas"`
	Topics            []TopicConfig `yaml:"topics"`
}

type TopicConfig struct {
	Name           string `yaml:"name"`
	Partitions     int32  `yaml:"partitions"`
	RetentionMs    int64  `yaml:"retentionMs"`
	RetentionBytes int64  `yaml:"retentionBytes"`
}

type DesiredTopic struct {
	Name              string
	Partitions        int32
	ReplicationFactor int16
	MinInsyncReplicas int16
	Configs           map[string]string
}

var validTopicName = regexp.MustCompile(
	`^[a-zA-Z0-9._-]{1,249}$`,
)

func LoadCatalogue(
	path string,
	environment string,
) ([]DesiredTopic, error) {
	path = strings.TrimSpace(path)
	environment = strings.TrimSpace(environment)

	if path == "" {
		return nil, fmt.Errorf("topic catalogue path is required")
	}

	if environment == "" {
		return nil, fmt.Errorf("environment is required")
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf(
			"read topic catalogue %q: %w",
			path,
			err,
		)
	}

	var catalogue Catalogue

	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)

	if err := decoder.Decode(&catalogue); err != nil {
		return nil, fmt.Errorf(
			"decode topic catalogue: %w",
			err,
		)
	}

	// Reject additional YAML documents.
	var extra any

	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf(
				"topic catalogue must contain exactly one YAML document",
			)
		}

		return nil, fmt.Errorf(
			"decode trailing YAML document: %w",
			err,
		)
	}

	if err := validateCatalogueHeader(catalogue); err != nil {
		return nil, err
	}

	if err := validateDefaults(catalogue.Defaults); err != nil {
		return nil, err
	}

	env, exists := catalogue.Environments[environment]
	if !exists {
		return nil, fmt.Errorf(
			"environment %q is not declared in the catalogue",
			environment,
		)
	}

	if err := validateEnvironment(environment, env); err != nil {
		return nil, err
	}

	return buildDesiredTopics(catalogue.Defaults, env)
}

func validateCatalogueHeader(c Catalogue) error {
	if c.APIVersion != "observa.io/v1" {
		return fmt.Errorf(
			"unsupported catalogue apiVersion %q",
			c.APIVersion,
		)
	}

	if c.Kind != "KafkaTopicCatalogue" {
		return fmt.Errorf(
			"unsupported catalogue kind %q",
			c.Kind,
		)
	}

	if len(c.Environments) == 0 {
		return fmt.Errorf(
			"catalogue must declare at least one environment",
		)
	}

	return nil
}

func validateDefaults(defaults TopicDefaults) error {
	// This provisioner currently manages delete-based retention only.
	if defaults.CleanupPolicy != "delete" {
		return fmt.Errorf(
			"unsupported cleanupPolicy %q: only delete is supported",
			defaults.CleanupPolicy,
		)
	}

	switch defaults.CompressionType {
	case "producer", "uncompressed", "gzip",
		"snappy", "lz4", "zstd":
	default:
		return fmt.Errorf(
			"unsupported compressionType %q",
			defaults.CompressionType,
		)
	}

	if defaults.MaxMessageBytes <= 0 ||
		int64(defaults.MaxMessageBytes) > 2147483647 {
		return fmt.Errorf(
			"maxMessageBytes must be between 1 and 2147483647",
		)
	}

	return nil
}

func validateEnvironment(
	name string,
	env EnvironmentConfig,
) error {
	if env.ReplicationFactor < 1 {
		return fmt.Errorf(
			"%s: replicationFactor must be at least 1",
			name,
		)
	}

	if env.MinInsyncReplicas < 1 ||
		env.MinInsyncReplicas > env.ReplicationFactor {
		return fmt.Errorf(
			"%s: minInsyncReplicas must be between 1 and replicationFactor",
			name,
		)
	}

	if len(env.Topics) == 0 {
		return fmt.Errorf(
			"%s: environment must contain at least one topic",
			name,
		)
	}

	seen := make(map[string]struct{}, len(env.Topics))

	for _, topic := range env.Topics {
		if topic.Name != strings.TrimSpace(topic.Name) ||
			!validTopicName.MatchString(topic.Name) ||
			topic.Name == "." ||
			topic.Name == ".." {
			return fmt.Errorf(
				"%s: invalid Kafka topic name %q",
				name,
				topic.Name,
			)
		}

		if _, exists := seen[topic.Name]; exists {
			return fmt.Errorf(
				"%s: duplicate topic %q",
				name,
				topic.Name,
			)
		}

		seen[topic.Name] = struct{}{}

		if topic.Partitions < 1 {
			return fmt.Errorf(
				"%s: %s partitions must be positive",
				name,
				topic.Name,
			)
		}

		if topic.RetentionMs <= 0 {
			return fmt.Errorf(
				"%s: %s retentionMs must be positive",
				name,
				topic.Name,
			)
		}

		if topic.RetentionBytes <= 0 {
			return fmt.Errorf(
				"%s: %s retentionBytes must be positive",
				name,
				topic.Name,
			)
		}
	}

	return nil
}

func buildDesiredTopics(
	defaults TopicDefaults,
	env EnvironmentConfig,
) ([]DesiredTopic, error) {
	result := make([]DesiredTopic, 0, len(env.Topics))

	for _, topic := range env.Topics {
		result = append(result, DesiredTopic{
			Name:              topic.Name,
			Partitions:        topic.Partitions,
			ReplicationFactor: env.ReplicationFactor,
			MinInsyncReplicas: env.MinInsyncReplicas,
			Configs: map[string]string{
				"cleanup.policy":      defaults.CleanupPolicy,
				"compression.type":    defaults.CompressionType,
				"max.message.bytes":   fmt.Sprint(defaults.MaxMessageBytes),
				"min.insync.replicas": fmt.Sprint(env.MinInsyncReplicas),
				"retention.ms":        fmt.Sprint(topic.RetentionMs),
				"retention.bytes":     fmt.Sprint(topic.RetentionBytes),
			},
		})
	}

	sort.Slice(result, func(i, j int) bool {
		return result[i].Name < result[j].Name
	})

	if err := validateDesiredTopics(result); err != nil {
		return nil, fmt.Errorf(
			"validate generated topic definitions: %w",
			err,
		)
	}

	return result, nil
}
