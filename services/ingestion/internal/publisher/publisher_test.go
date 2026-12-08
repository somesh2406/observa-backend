package publisher

import (
	"testing"
	"time"
)

func TestNewKafkaRejectsMissingBrokers(t *testing.T) {
	_, err := NewKafka(Options{Topic: "events", DeliveryTimeout: time.Second})
	if err == nil {
		t.Fatal("expected missing brokers to fail")
	}
}

func TestNewKafkaRejectsMissingTopic(t *testing.T) {
	_, err := NewKafka(Options{Brokers: []string{"127.0.0.1:9092"}, DeliveryTimeout: time.Second})
	if err == nil {
		t.Fatal("expected missing topic to fail")
	}
}

func TestNewKafkaRejectsPartialSASLCredentials(t *testing.T) {
	_, err := NewKafka(Options{
		Brokers: []string{"127.0.0.1:9092"}, Topic: "events",
		DeliveryTimeout: time.Second, SASLMechanism: "PLAIN", Username: "user",
	})
	if err == nil {
		t.Fatal("expected partial SASL credentials to fail")
	}
}

func TestNewKafkaRejectsUnknownSASLMechanism(t *testing.T) {
	_, err := NewKafka(Options{
		Brokers: []string{"127.0.0.1:9092"}, Topic: "events",
		DeliveryTimeout: time.Second, SASLMechanism: "UNKNOWN", Username: "user", Password: "pass",
	})
	if err == nil {
		t.Fatal("expected unsupported SASL mechanism to fail")
	}
}

func TestKafkaRecordKeyUsesTenantAndSourceWithoutSession(t *testing.T) {
	got := string(kafkaRecordKey("tenant-a", "source-b", ""))
	if got != "tenant-a:source-b" {
		t.Fatalf("key=%q, want tenant-a:source-b", got)
	}
}

func TestKafkaRecordKeyIncludesSessionAndExcludesEventID(t *testing.T) {
	got := string(kafkaRecordKey("tenant-a", "source-b", "session-c"))
	if got != "tenant-a:source-b:session-c" {
		t.Fatalf("key=%q, want tenant-a:source-b:session-c", got)
	}
}

func TestBuildRecordHeadersCarriesCompleteEvidenceReference(t *testing.T) {
	receivedAt := time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)
	ref := EvidenceReference{Bucket: "raw", Key: "v1/key.json", VersionID: "version-1", SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Size: 42}
	headers, err := buildRecordHeaders("tenant", "source", "ingestion", receivedAt, ref)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]string, len(headers))
	for _, header := range headers {
		got[header.Key] = string(header.Value)
	}
	for key, want := range map[string]string{"observa_evidence_bucket": "raw", "observa_evidence_key": "v1/key.json", "observa_evidence_version_id": "version-1", "observa_evidence_sha256": ref.SHA256, "observa_evidence_size": "42"} {
		if got[key] != want {
			t.Fatalf("header %s=%q, want %q", key, got[key], want)
		}
	}
}

func TestBuildRecordHeadersRejectsPartialEvidenceReference(t *testing.T) {
	if _, err := buildRecordHeaders("tenant", "source", "ingestion", time.Now(), EvidenceReference{Bucket: "raw"}); err == nil {
		t.Fatal("expected partial evidence reference to fail")
	}
}
