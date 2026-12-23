package kafkatopics

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

func testDesiredTopic() DesiredTopic {
	return DesiredTopic{
		Name:              "observa.events.v1",
		Partitions:        1,
		ReplicationFactor: 1,
		MinInsyncReplicas: 1,
		Configs: map[string]string{
			"min.insync.replicas": "1",
		},
	}
}

func healthyPartition() kadm.PartitionDetail {
	return kadm.PartitionDetail{
		Topic:           "observa.events.v1",
		Partition:       0,
		Leader:          1,
		Replicas:        []int32{1},
		ISR:             []int32{1},
		OfflineReplicas: []int32{},
	}
}

func TestValidateTopicReadiness(t *testing.T) {
	desired := testDesiredTopic()

	tests := []struct {
		name      string
		detail    kadm.TopicDetail
		wantReady bool
		wantError bool
	}{
		{
			name: "healthy topic",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{0: healthyPartition()},
			},
			wantReady: true,
		},
		{
			name: "no partitions",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{},
			},
		},
		{
			name: "missing leader",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{0: func() kadm.PartitionDetail {
					p := healthyPartition()
					p.Leader = -1
					return p
				}()},
			},
		},
		{
			name: "insufficient ISR",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{0: func() kadm.PartitionDetail {
					p := healthyPartition()
					p.ISR = nil
					return p
				}()},
			},
		},
		{
			name: "offline replica",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{0: func() kadm.PartitionDetail {
					p := healthyPartition()
					p.OfflineReplicas = []int32{2}
					return p
				}()},
			},
		},
		{
			name: "leader not in ISR",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{0: func() kadm.PartitionDetail {
					p := healthyPartition()
					p.ISR = []int32{2}
					return p
				}()},
			},
		},
		{
			name: "wrong replication factor",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{0: func() kadm.PartitionDetail {
					p := healthyPartition()
					p.Replicas = []int32{1, 2}
					return p
				}()},
			},
			wantError: true,
		},
		{
			name: "transient partition metadata error",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{
					0: {Partition: 0, Err: kerr.LeaderNotAvailable},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ready, reason, err := validateTopicReadiness(tt.detail, desired)

			if tt.wantError && err == nil {
				t.Fatal("expected error")
			}

			if !tt.wantError && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if ready != tt.wantReady {
				t.Errorf(
					"ready = %v, want %v; reason=%s",
					ready,
					tt.wantReady,
					reason,
				)
			}
		})
	}
}

func TestValidateTopicReadinessRequiresMinISR(t *testing.T) {
	desired := testDesiredTopic()
	desired.ReplicationFactor = 3
	desired.MinInsyncReplicas = 2

	partition := healthyPartition()
	partition.Replicas = []int32{1, 2, 3}
	partition.ISR = []int32{1}

	detail := kadm.TopicDetail{
		Partitions: kadm.PartitionDetails{0: partition},
	}

	ready, _, err := validateTopicReadiness(detail, desired)

	if err != nil {
		t.Fatal(err)
	}

	if ready {
		t.Fatal("topic must not be ready with ISR below minimum")
	}
}

func TestValidateTopicReadinessRejectsUnexpectedPartition(t *testing.T) {
	desired := testDesiredTopic()

	detail := kadm.TopicDetail{
		Partitions: kadm.PartitionDetails{
			0: healthyPartition(),
			1: healthyPartition(),
		},
	}

	if _, _, err := validateTopicReadiness(detail, desired); err == nil {
		t.Fatal("expected partition drift error")
	}
}

func TestIsKafkaError(t *testing.T) {
	err := fmt.Errorf(
		"create topic: %w",
		kerr.TopicAlreadyExists,
	)

	if !isKafkaError(err, kerr.TopicAlreadyExists) {
		t.Fatal("expected wrapped TOPIC_ALREADY_EXISTS to match")
	}

	if isKafkaError(err, kerr.UnknownTopicOrPartition) {
		t.Fatal("unexpected Kafka error match")
	}
}

func TestIsRetryable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "unknown topic",
			err:  kerr.UnknownTopicOrPartition,
			want: true,
		},
		{
			name: "leader unavailable",
			err:  kerr.LeaderNotAvailable,
			want: true,
		},
		{
			name: "authorization failure",
			err:  kerr.ClusterAuthorizationFailed,
			want: false,
		},
		{
			name: "wrapped transient error",
			err: fmt.Errorf(
				"metadata request: %w",
				kerr.LeaderNotAvailable,
			),
			want: true,
		},
		{
			name: "transport error",
			err:  fmt.Errorf("connection reset"),
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := isRetryable(tt.err)

			if got != tt.want {
				t.Errorf(
					"isRetryable() = %v, want %v",
					got,
					tt.want,
				)
			}
		})
	}
}

// fakeTopicPartitionAdmin isolates partition reconciliation from a live broker.
type fakeTopicPartitionAdmin struct {
	details        kadm.TopicDetails
	updateErr      error
	responseErr    error
	listErr        error
	updateCalls    int
	updateTarget   int
	applyBeforeErr bool
}

func (f *fakeTopicPartitionAdmin) ListTopics(
	_ context.Context,
	topics ...string,
) (kadm.TopicDetails, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}

	result := make(kadm.TopicDetails)

	for _, topic := range topics {
		if detail, ok := f.details[topic]; ok {
			result[topic] = detail
		}
	}

	return result, nil
}

func (f *fakeTopicPartitionAdmin) UpdatePartitions(
	_ context.Context,
	set int,
	topics ...string,
) (kadm.CreatePartitionsResponses, error) {
	f.updateCalls++
	f.updateTarget = set

	shouldApply := f.applyBeforeErr ||
		(f.updateErr == nil && f.responseErr == nil)

	if shouldApply {
		for _, topic := range topics {
			detail := f.details[topic]

			if detail.Partitions == nil {
				detail.Partitions = make(kadm.PartitionDetails)
			}

			var template kadm.PartitionDetail

			if len(detail.Partitions) > 0 {
				template = detail.Partitions[0]
			}

			for id := len(detail.Partitions); id < set; id++ {
				partition := template
				partition.Topic = topic
				partition.Partition = int32(id)
				detail.Partitions[int32(id)] = partition
			}

			f.details[topic] = detail
		}
	}

	if f.updateErr != nil {
		return nil, f.updateErr
	}

	responses := make(
		kadm.CreatePartitionsResponses,
		len(topics),
	)

	for _, topic := range topics {
		responses[topic] = kadm.CreatePartitionsResponse{
			Topic: topic,
			Err:   f.responseErr,
		}
	}

	return responses, nil
}

func existingTopicDetail(
	partitionCount int,
	replicas []int32,
) kadm.TopicDetail {
	partitions := make(kadm.PartitionDetails, partitionCount)

	for id := 0; id < partitionCount; id++ {
		partitions[int32(id)] = kadm.PartitionDetail{
			Topic:           "observa.events.v1",
			Partition:       int32(id),
			Leader:          replicas[0],
			Replicas:        append([]int32(nil), replicas...),
			ISR:             append([]int32(nil), replicas...),
			OfflineReplicas: []int32{},
		}
	}

	return kadm.TopicDetail{
		Topic:      "observa.events.v1",
		Partitions: partitions,
	}
}

func TestValidateExistingTopicForExpansion(t *testing.T) {
	desired := testDesiredTopic()
	desired.Partitions = 3

	tests := []struct {
		name      string
		detail    kadm.TopicDetail
		wantCount int
		wantError bool
	}{
		{
			name:      "valid existing topic can expand",
			detail:    existingTopicDetail(1, []int32{1}),
			wantCount: 1,
		},
		{
			name:      "already at desired count",
			detail:    existingTopicDetail(3, []int32{1}),
			wantCount: 3,
		},
		{
			name:      "partition count cannot be reduced",
			detail:    existingTopicDetail(4, []int32{1}),
			wantError: true,
		},
		{
			name:      "replication factor mismatch",
			detail:    existingTopicDetail(1, []int32{1, 2}),
			wantError: true,
		},
		{
			name: "empty topic metadata",
			detail: kadm.TopicDetail{
				Topic:      desired.Name,
				Partitions: kadm.PartitionDetails{},
			},
			wantError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := validateExistingTopicForExpansion(
				tt.detail,
				desired,
			)

			if tt.wantError {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if got != tt.wantCount {
				t.Fatalf(
					"current partitions = %d, want %d",
					got,
					tt.wantCount,
				)
			}
		})
	}
}

func TestEnsureTopicPartitions(t *testing.T) {
	desired := testDesiredTopic()
	desired.Partitions = 3

	tests := []struct {
		name            string
		initial         kadm.TopicDetail
		admin           *fakeTopicPartitionAdmin
		wantErr         bool
		wantUpdateCalls int
		wantFinalCount  int
	}{
		{
			name:    "expands existing topic",
			initial: existingTopicDetail(1, []int32{1}),
			admin: &fakeTopicPartitionAdmin{
				details: kadm.TopicDetails{
					desired.Name: existingTopicDetail(1, []int32{1}),
				},
			},
			wantUpdateCalls: 1,
			wantFinalCount:  3,
		},
		{
			name:    "does not update matching topic",
			initial: existingTopicDetail(3, []int32{1}),
			admin: &fakeTopicPartitionAdmin{
				details: kadm.TopicDetails{
					desired.Name: existingTopicDetail(3, []int32{1}),
				},
			},
			wantFinalCount: 3,
		},
		{
			name:    "rejects RF drift before update",
			initial: existingTopicDetail(1, []int32{1, 2}),
			admin: &fakeTopicPartitionAdmin{
				details: kadm.TopicDetails{
					desired.Name: existingTopicDetail(1, []int32{1, 2}),
				},
			},
			wantErr: true,
		},
		{
			name:    "confirms update applied despite transport error",
			initial: existingTopicDetail(1, []int32{1}),
			admin: &fakeTopicPartitionAdmin{
				details: kadm.TopicDetails{
					desired.Name: existingTopicDetail(1, []int32{1}),
				},
				updateErr:      errors.New("connection reset"),
				applyBeforeErr: true,
			},
			wantUpdateCalls: 1,
			wantFinalCount:  3,
		},
		{
			name:    "returns error when update was not applied",
			initial: existingTopicDetail(1, []int32{1}),
			admin: &fakeTopicPartitionAdmin{
				details: kadm.TopicDetails{
					desired.Name: existingTopicDetail(1, []int32{1}),
				},
				updateErr: errors.New("connection reset"),
			},
			wantErr:         true,
			wantUpdateCalls: 1,
			wantFinalCount:  1,
		},
		{
			name:    "confirms per-topic error if expansion completed concurrently",
			initial: existingTopicDetail(1, []int32{1}),
			admin: &fakeTopicPartitionAdmin{
				details: kadm.TopicDetails{
					desired.Name: existingTopicDetail(1, []int32{1}),
				},
				responseErr:    errors.New("partition update rejected"),
				applyBeforeErr: true,
			},
			wantUpdateCalls: 1,
			wantFinalCount:  3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			provisioner := &Provisioner{
				partitionAdmin: tt.admin,
			}

			err := provisioner.ensureTopicPartitions(
				context.Background(),
				desired,
				tt.initial,
			)

			if tt.wantErr && err == nil {
				t.Fatal("expected error")
			}

			if !tt.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if tt.admin.updateCalls != tt.wantUpdateCalls {
				t.Fatalf(
					"update calls = %d, want %d",
					tt.admin.updateCalls,
					tt.wantUpdateCalls,
				)
			}

			if tt.wantFinalCount > 0 {
				got := len(tt.admin.details[desired.Name].Partitions)

				if got != tt.wantFinalCount {
					t.Fatalf(
						"final partition count = %d, want %d",
						got,
						tt.wantFinalCount,
					)
				}
			}
		})
	}
}

// fakeTopicConfigReader serves a sequence of DescribeConfigs answers, repeating
// the last one, to mimic a broker that has not yet applied a config change.
type fakeTopicConfigReader struct {
	responses []map[string]string
	calls     int
}

func (f *fakeTopicConfigReader) DescribeTopicConfigs(
	_ context.Context,
	topics ...string,
) (kadm.ResourceConfigs, error) {
	index := f.calls
	if index >= len(f.responses) {
		index = len(f.responses) - 1
	}
	f.calls++

	configs := make([]kadm.Config, 0, len(f.responses[index]))
	for key, value := range f.responses[index] {
		configs = append(configs, kadm.Config{
			Key:   key,
			Value: kadm.StringPtr(value),
		})
	}

	return kadm.ResourceConfigs{{Name: topics[0], Configs: configs}}, nil
}

func TestVerifyConfigsWaitsForPropagation(t *testing.T) {
	desired := testDesiredTopic()
	desired.Configs["retention.bytes"] = "107374182400"

	stale := make(map[string]string, len(desired.Configs))
	for key, value := range desired.Configs {
		stale[key] = value
	}
	stale["retention.bytes"] = "53687091200"

	reader := &fakeTopicConfigReader{
		responses: []map[string]string{stale, stale, desired.Configs},
	}
	provisioner := &Provisioner{configReader: reader}

	if err := provisioner.verifyConfigs(context.Background(), desired); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if reader.calls != 3 {
		t.Fatalf("describe calls = %d, want 3", reader.calls)
	}
}

func TestVerifyConfigsReportsPersistentDrift(t *testing.T) {
	desired := testDesiredTopic()
	desired.Configs["retention.bytes"] = "107374182400"

	drifted := make(map[string]string, len(desired.Configs))
	for key, value := range desired.Configs {
		drifted[key] = value
	}
	drifted["retention.bytes"] = "1"

	provisioner := &Provisioner{
		configReader: &fakeTopicConfigReader{
			responses: []map[string]string{drifted},
		},
	}

	// The parent deadline ends the wait early; the drift must still surface
	// as a context error rather than a false success.
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()

	if err := provisioner.verifyConfigs(ctx, desired); err == nil {
		t.Fatal("expected error for configuration that never converges")
	}
}

func TestConfigDrift(t *testing.T) {
	desired := testDesiredTopic()

	if err := configDrift(desired, desired.Configs); err != nil {
		t.Fatalf("unexpected drift: %v", err)
	}

	if err := configDrift(desired, map[string]string{}); err == nil {
		t.Fatal("expected error for missing configuration")
	}
}
