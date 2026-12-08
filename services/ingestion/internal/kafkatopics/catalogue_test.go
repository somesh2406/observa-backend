package kafkatopics

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const validCatalogue = `
apiVersion: observa.io/v1
kind: KafkaTopicCatalogue
defaults:
  cleanupPolicy: delete
  compressionType: producer
  maxMessageBytes: 1048576
environments:
  local:
    replicationFactor: 1
    minInsyncReplicas: 1
    topics:
      - name: observa.events.v1
        partitions: 1
        retentionMs: 259200000
        retentionBytes: 53687091200
`

func writeCatalogue(t *testing.T, content string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "topics.yaml")

	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}

	return path
}

func TestLoadCatalogue(t *testing.T) {
	path := writeCatalogue(t, validCatalogue)

	topics, err := LoadCatalogue(path, "local")
	if err != nil {
		t.Fatalf("LoadCatalogue() error = %v", err)
	}

	if len(topics) != 1 {
		t.Fatalf("topic count = %d, want 1", len(topics))
	}

	got := topics[0]

	if got.Name != "observa.events.v1" {
		t.Errorf("name = %q", got.Name)
	}

	if got.Partitions != 1 {
		t.Errorf("partitions = %d", got.Partitions)
	}

	if got.ReplicationFactor != 1 {
		t.Errorf("replication factor = %d", got.ReplicationFactor)
	}

	if got.MinInsyncReplicas != 1 {
		t.Errorf("min ISR = %d", got.MinInsyncReplicas)
	}

	if got.Configs["retention.ms"] != "259200000" {
		t.Errorf("retention.ms = %q", got.Configs["retention.ms"])
	}

	if got.Configs["retention.bytes"] != "53687091200" {
		t.Errorf("retention.bytes = %q", got.Configs["retention.bytes"])
	}
}

func TestLoadCatalogueRejectsUnknownEnvironment(t *testing.T) {
	path := writeCatalogue(t, validCatalogue)

	_, err := LoadCatalogue(path, "production")
	if err == nil {
		t.Fatal("expected unknown environment error")
	}
}

func TestLoadCatalogueRejectsDuplicateTopics(t *testing.T) {
	input := strings.Replace(
		validCatalogue,
		"        retentionBytes: 53687091200\n",
		"        retentionBytes: 53687091200\n"+
			"      - name: observa.events.v1\n"+
			"        partitions: 1\n"+
			"        retentionMs: 259200000\n"+
			"        retentionBytes: 53687091200\n",
		1,
	)

	path := writeCatalogue(t, input)

	_, err := LoadCatalogue(path, "local")
	if err == nil {
		t.Fatal("expected duplicate topic error")
	}
}

func TestLoadCatalogueRejectsInvalidPartitions(t *testing.T) {
	input := strings.Replace(
		validCatalogue,
		"partitions: 1",
		"partitions: 0",
		1,
	)

	path := writeCatalogue(t, input)

	_, err := LoadCatalogue(path, "local")
	if err == nil {
		t.Fatal("expected invalid partitions error")
	}
}

func TestLoadCatalogueRejectsMinISRAboveReplicationFactor(t *testing.T) {
	input := strings.Replace(
		validCatalogue,
		"minInsyncReplicas: 1",
		"minInsyncReplicas: 2",
		1,
	)

	path := writeCatalogue(t, input)

	_, err := LoadCatalogue(path, "local")
	if err == nil {
		t.Fatal("expected invalid ISR error")
	}
}

func TestLoadCatalogueRejectsUnknownFields(t *testing.T) {
	input := strings.Replace(
		validCatalogue,
		"  maxMessageBytes: 1048576",
		"  maxMessageBytes: 1048576\n  unexpectedField: true",
		1,
	)

	path := writeCatalogue(t, input)

	_, err := LoadCatalogue(path, "local")
	if err == nil {
		t.Fatal("expected unknown field error")
	}
}

func TestLoadCatalogueRejectsTrailingDocuments(t *testing.T) {
	input := validCatalogue + `
---
apiVersion: observa.io/v1
kind: KafkaTopicCatalogue
`

	path := writeCatalogue(t, input)

	_, err := LoadCatalogue(path, "local")
	if err == nil {
		t.Fatal("expected multiple document error")
	}
}

func TestLoadCatalogueRejectsInvalidCompression(t *testing.T) {
	input := strings.Replace(
		validCatalogue,
		"compressionType: producer",
		"compressionType: invalid",
		1,
	)

	path := writeCatalogue(t, input)

	_, err := LoadCatalogue(path, "local")
	if err == nil {
		t.Fatal("expected invalid compression error")
	}
}

func TestLoadCatalogueRejectsInvalidRetention(t *testing.T) {
	input := strings.Replace(
		validCatalogue,
		"retentionMs: 259200000",
		"retentionMs: -1",
		1,
	)

	path := writeCatalogue(t, input)

	_, err := LoadCatalogue(path, "local")
	if err == nil {
		t.Fatal("expected invalid retention error")
	}
}

func TestLoadCatalogueRejectsReservedTopicNames(t *testing.T) {
	for _, name := range []string{".", ".."} {
		t.Run(name, func(t *testing.T) {
			input := strings.Replace(
				validCatalogue,
				"observa.events.v1",
				name,
				1,
			)

			path := writeCatalogue(t, input)

			_, err := LoadCatalogue(path, "local")
			if err == nil {
				t.Fatalf("expected invalid topic name error for %q", name)
			}
		})
	}
}

func TestLoadCatalogueRejectsEmptyEnvironment(t *testing.T) {
	path := writeCatalogue(t, validCatalogue)

	_, err := LoadCatalogue(path, " ")
	if err == nil {
		t.Fatal("expected empty environment error")
	}
}

func TestLoadCatalogueRejectsInvalidMessageSize(t *testing.T) {
	input := strings.Replace(
		validCatalogue,
		"maxMessageBytes: 1048576",
		"maxMessageBytes: 0",
		1,
	)

	path := writeCatalogue(t, input)

	_, err := LoadCatalogue(path, "local")
	if err == nil {
		t.Fatal("expected invalid message size error")
	}
}

func TestBuildDesiredTopicsIsDeterministic(t *testing.T) {
	defaults := TopicDefaults{
		CleanupPolicy:   "delete",
		CompressionType: "producer",
		MaxMessageBytes: 1048576,
	}

	env := EnvironmentConfig{
		ReplicationFactor: 1,
		MinInsyncReplicas: 1,
		Topics: []TopicConfig{
			{
				Name:           "observa.events.v1",
				Partitions:     1,
				RetentionMs:    259200000,
				RetentionBytes: 53687091200,
			},
			{
				Name:           "observa.events.dlq.v1",
				Partitions:     1,
				RetentionMs:    259200000,
				RetentionBytes: 10737418240,
			},
		},
	}

	topics, err := buildDesiredTopics(defaults, env)
	if err != nil {
		t.Fatalf("buildDesiredTopics() error = %v", err)
	}

	if len(topics) != 2 {
		t.Fatalf("topic count = %d, want 2", len(topics))
	}

	if topics[0].Name != "observa.events.dlq.v1" {
		t.Errorf("first topic = %q", topics[0].Name)
	}

	if topics[1].Name != "observa.events.v1" {
		t.Errorf("second topic = %q", topics[1].Name)
	}
}
