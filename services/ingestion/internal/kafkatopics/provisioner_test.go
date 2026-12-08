package kafkatopics

import (
	"fmt"
	"testing"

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
				Partitions: kadm.PartitionDetails{
					0: healthyPartition(),
				},
			},
			wantReady: true,
		},
		{
			name: "no partitions",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{},
			},
			wantReady: false,
		},
		{
			name: "missing leader",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{
					0: func() kadm.PartitionDetail {
						p := healthyPartition()
						p.Leader = -1
						return p
					}(),
				},
			},
			wantReady: false,
		},
		{
			name: "insufficient ISR",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{
					0: func() kadm.PartitionDetail {
						p := healthyPartition()
						p.ISR = nil
						return p
					}(),
				},
			},
			wantReady: false,
		},
		{
			name: "offline replica",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{
					0: func() kadm.PartitionDetail {
						p := healthyPartition()
						p.OfflineReplicas = []int32{2}
						return p
					}(),
				},
			},
			wantReady: false,
		},
		{
			name: "leader not in ISR",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{
					0: func() kadm.PartitionDetail {
						p := healthyPartition()
						p.ISR = []int32{2}
						return p
					}(),
				},
			},
			wantReady: false,
		},
		{
			name: "wrong replication factor",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{
					0: func() kadm.PartitionDetail {
						p := healthyPartition()
						p.Replicas = []int32{1, 2}
						return p
					}(),
				},
			},
			wantError: true,
		},
		{
			name: "transient partition metadata error",
			detail: kadm.TopicDetail{
				Partitions: kadm.PartitionDetails{
					0: kadm.PartitionDetail{
						Partition: 0,
						Err:       kerr.LeaderNotAvailable,
					},
				},
			},
			wantReady: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ready, reason, err := validateTopicReadiness(
				tt.detail,
				desired,
			)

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
		Partitions: kadm.PartitionDetails{
			0: partition,
		},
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

	_, _, err := validateTopicReadiness(detail, desired)

	if err == nil {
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
