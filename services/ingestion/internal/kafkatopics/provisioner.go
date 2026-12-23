package kafkatopics

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	metadataWaitTimeout = 30 * time.Second
	// Topic configuration changes are applied by the Kafka controller and
	// reach the broker answering DescribeConfigs asynchronously, so a read
	// made right after a successful alter can still return the old value.
	configWaitTimeout = 30 * time.Second
	initialRetryDelay = 250 * time.Millisecond
	maxRetryDelay     = 2 * time.Second
)

type topicPartitionAdmin interface {
	ListTopics(ctx context.Context, topics ...string) (kadm.TopicDetails, error)
	UpdatePartitions(ctx context.Context, set int, topics ...string) (kadm.CreatePartitionsResponses, error)
}

type topicConfigReader interface {
	DescribeTopicConfigs(ctx context.Context, topics ...string) (kadm.ResourceConfigs, error)
}

type Provisioner struct {
	admin          *kadm.Client
	partitionAdmin topicPartitionAdmin
	configReader   topicConfigReader
}

func NewProvisioner(client *kgo.Client) *Provisioner {
	if client == nil {
		return &Provisioner{}
	}

	admin := kadm.NewClient(client)
	return &Provisioner{
		admin:          admin,
		partitionAdmin: admin,
		configReader:   admin,
	}
}

func (p *Provisioner) Close() {
	if p != nil && p.admin != nil {
		p.admin.Close()
	}
}

func (p *Provisioner) Run(
	ctx context.Context,
	desired []DesiredTopic,
) error {
	if p == nil || p.admin == nil {
		return errors.New("Kafka admin client is not initialized")
	}

	if ctx == nil {
		return errors.New("context cannot be nil")
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if len(desired) == 0 {
		return errors.New("no topics requested for provisioning")
	}

	if err := validateDesiredTopics(desired); err != nil {
		return fmt.Errorf("validate desired topics: %w", err)
	}

	brokers, err := p.admin.BrokerMetadata(ctx)
	if err != nil {
		return fmt.Errorf("describe Kafka brokers: %w", err)
	}

	brokerCount := len(brokers.Brokers)
	if brokerCount == 0 {
		return errors.New("Kafka returned no available brokers")
	}

	for _, topic := range desired {
		if int(topic.ReplicationFactor) > brokerCount {
			return fmt.Errorf(
				"topic %s: replication factor %d exceeds available broker count %d",
				topic.Name,
				topic.ReplicationFactor,
				brokerCount,
			)
		}
	}

	// Make execution deterministic without modifying the caller's slice.
	topics := append([]DesiredTopic(nil), desired...)

	sort.Slice(topics, func(i, j int) bool {
		return topics[i].Name < topics[j].Name
	})

	for _, topic := range topics {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := p.reconcileTopic(ctx, topic); err != nil {
			return fmt.Errorf(
				"reconcile topic %s: %w",
				topic.Name,
				err,
			)
		}
	}

	return nil
}

func validateDesiredTopics(topics []DesiredTopic) error {
	seen := make(map[string]struct{}, len(topics))

	for _, topic := range topics {
		if !validTopicName.MatchString(topic.Name) ||
			topic.Name == "." ||
			topic.Name == ".." {
			return fmt.Errorf("invalid topic name %q", topic.Name)
		}

		if _, exists := seen[topic.Name]; exists {
			return fmt.Errorf("duplicate topic %q", topic.Name)
		}
		seen[topic.Name] = struct{}{}

		if topic.Partitions < 1 {
			return fmt.Errorf(
				"%s: partitions must be positive",
				topic.Name,
			)
		}

		if topic.ReplicationFactor < 1 {
			return fmt.Errorf(
				"%s: replication factor must be positive",
				topic.Name,
			)
		}

		if topic.MinInsyncReplicas < 1 ||
			topic.MinInsyncReplicas > topic.ReplicationFactor {
			return fmt.Errorf(
				"%s: min ISR must be between 1 and replication factor",
				topic.Name,
			)
		}

		if len(topic.Configs) == 0 {
			return fmt.Errorf(
				"%s: topic configurations cannot be empty",
				topic.Name,
			)
		}

		for key, value := range topic.Configs {
			if key == "" || value == "" {
				return fmt.Errorf(
					"%s: configuration keys and values cannot be empty",
					topic.Name,
				)
			}
		}

		requiredConfigs := []string{
			"cleanup.policy",
			"compression.type",
			"max.message.bytes",
			"min.insync.replicas",
			"retention.ms",
			"retention.bytes",
		}

		for _, key := range requiredConfigs {
			if _, exists := topic.Configs[key]; !exists {
				return fmt.Errorf(
					"%s: required configuration %q is missing",
					topic.Name,
					key,
				)
			}
		}

		configuredISR, err := strconv.ParseInt(
			topic.Configs["min.insync.replicas"],
			10,
			16,
		)

		if err != nil || configuredISR != int64(topic.MinInsyncReplicas) {
			return fmt.Errorf(
				"%s: min.insync.replicas configuration does not match desired ISR policy",
				topic.Name,
			)
		}
	}

	return nil
}

func (p *Provisioner) reconcileTopic(
	ctx context.Context,
	desired DesiredTopic,
) error {
	topics, err := p.admin.ListTopics(ctx)
	if err != nil {
		return fmt.Errorf("list topics: %w", err)
	}

	if !topics.Has(desired.Name) {
		if err := p.createTopic(ctx, desired); err != nil {
			return err
		}
	} else {
		fmt.Printf(
			"topic exists; checking partition configuration topic=%s\n",
			desired.Name,
		)

		if err := p.ensureTopicPartitions(
			ctx,
			desired,
			topics[desired.Name],
		); err != nil {
			return err
		}
	}

	// Creation acknowledgement is not equivalent to readiness.
	if err := p.waitForTopicReady(ctx, desired); err != nil {
		return fmt.Errorf("topic readiness verification: %w", err)
	}

	if err := p.reconcileConfigs(ctx, desired); err != nil {
		return err
	}

	if err := p.verifyConfigs(ctx, desired); err != nil {
		return err
	}

	fmt.Printf(
		"verified topic=%s partitions=%d replication=%d min_isr=%d\n",
		desired.Name,
		desired.Partitions,
		desired.ReplicationFactor,
		desired.MinInsyncReplicas,
	)

	return nil
}

func (p *Provisioner) createTopic(
	ctx context.Context,
	desired DesiredTopic,
) error {
	configs := make(map[string]*string, len(desired.Configs))

	for key, value := range desired.Configs {
		configs[key] = kadm.StringPtr(value)
	}

	response, err := p.admin.CreateTopic(
		ctx,
		desired.Partitions,
		desired.ReplicationFactor,
		configs,
		desired.Name,
	)

	if err != nil {
		return fmt.Errorf("create topic request: %w", err)
	}

	if response.Err != nil {
		// Another provisioner may have created the topic between
		// ListTopics and CreateTopic. Verify it instead of failing.
		if !isKafkaError(response.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf(
				"create topic response: %w",
				response.Err,
			)
		}

		fmt.Printf(
			"topic created concurrently; reconciling topic=%s\n",
			desired.Name,
		)

		existing, listErr := p.partitionAdmin.ListTopics(ctx, desired.Name)
		if listErr != nil {
			return fmt.Errorf(
				"list concurrently created topic %s: %w",
				desired.Name,
				listErr,
			)
		}

		detail, found := existing[desired.Name]
		if !found {
			return fmt.Errorf(
				"topic %s already exists but was not returned by Kafka metadata",
				desired.Name,
			)
		}

		return p.ensureTopicPartitions(ctx, desired, detail)
	}

	fmt.Printf(
		"created topic=%s partitions=%d replication=%d\n",
		desired.Name,
		desired.Partitions,
		desired.ReplicationFactor,
	)

	return nil
}

func (p *Provisioner) waitForTopicReady(
	ctx context.Context,
	desired DesiredTopic,
) error {
	waitCtx, cancel := context.WithTimeout(
		ctx,
		metadataWaitTimeout,
	)
	defer cancel()

	delay := initialRetryDelay
	var lastReason string

	for {
		if err := waitCtx.Err(); err != nil {
			if errors.Is(err, context.DeadlineExceeded) &&
				ctx.Err() == nil {
				return fmt.Errorf(
					"topic %s did not become ready within %s; last observation: %s",
					desired.Name,
					metadataWaitTimeout,
					lastReason,
				)
			}

			return err
		}

		metadata, err := p.admin.Metadata(
			waitCtx,
			desired.Name,
		)

		if err != nil {
			if !isRetryable(err) {
				return fmt.Errorf(
					"fetch topic metadata: %w",
					err,
				)
			}

			lastReason = err.Error()
		} else {
			detail, exists := metadata.Topics[desired.Name]

			if !exists {
				lastReason = "topic not present in metadata"
			} else if detail.Err != nil {
				if !isRetryable(detail.Err) {
					return fmt.Errorf(
						"topic metadata: %w",
						detail.Err,
					)
				}

				lastReason = detail.Err.Error()
			} else {
				ready, reason, validationErr :=
					validateTopicReadiness(detail, desired)

				if validationErr != nil {
					return validationErr
				}

				if ready {
					return nil
				}

				lastReason = reason
			}
		}

		if err := sleepContext(waitCtx, delay); err != nil {
			if errors.Is(err, context.DeadlineExceeded) &&
				ctx.Err() == nil {
				return fmt.Errorf(
					"topic %s did not become ready within %s; last observation: %s",
					desired.Name,
					metadataWaitTimeout,
					lastReason,
				)
			}

			return err
		}

		delay *= 2
		if delay > maxRetryDelay {
			delay = maxRetryDelay
		}
	}
}

func validateTopicReadiness(
	detail kadm.TopicDetail,
	desired DesiredTopic,
) (bool, string, error) {
	actualPartitions := len(detail.Partitions)

	// Fewer partitions than expected means Kafka metadata
	// is not fully visible yet. This is a retryable condition.
	if actualPartitions < int(desired.Partitions) {
		return false, fmt.Sprintf(
			"partitions are not yet fully visible: desired=%d actual=%d",
			desired.Partitions,
			actualPartitions,
		), nil
	}

	// More partitions than expected indicates configuration drift.
	if actualPartitions > int(desired.Partitions) {
		return false, "", fmt.Errorf(
			"partition drift: desired=%d actual=%d",
			desired.Partitions,
			actualPartitions,
		)
	}

	for partitionID := int32(0); partitionID < desired.Partitions; partitionID++ {
		partition, exists := detail.Partitions[partitionID]

		if !exists {
			return false, fmt.Sprintf(
				"partition %d is not yet visible",
				partitionID,
			), nil
		}

		// Handle partition metadata errors.
		if partition.Err != nil {
			if !isRetryable(partition.Err) {
				return false, "", fmt.Errorf(
					"partition %d metadata: %w",
					partitionID,
					partition.Err,
				)
			}

			return false, fmt.Sprintf(
				"partition %d metadata is not ready: %v",
				partitionID,
				partition.Err,
			), nil
		}

		// Verify configured replication factor.
		if len(partition.Replicas) != int(desired.ReplicationFactor) {
			return false, "", fmt.Errorf(
				"partition %d replica drift: desired=%d actual=%d",
				partitionID,
				desired.ReplicationFactor,
				len(partition.Replicas),
			)
		}

		// No offline replicas are acceptable for readiness.
		if len(partition.OfflineReplicas) > 0 {
			return false, fmt.Sprintf(
				"partition %d has offline replicas: %v",
				partitionID,
				partition.OfflineReplicas,
			), nil
		}

		// Verify minimum in-sync replicas.
		if len(partition.ISR) < int(desired.MinInsyncReplicas) {
			return false, fmt.Sprintf(
				"partition %d ISR is not ready: required=%d actual=%d",
				partitionID,
				desired.MinInsyncReplicas,
				len(partition.ISR),
			), nil
		}

		// A valid leader must exist.
		if partition.Leader < 0 {
			return false, fmt.Sprintf(
				"partition %d has no leader",
				partitionID,
			), nil
		}

		// The partition leader must be in the ISR.
		if !containsBroker(partition.ISR, partition.Leader) {
			return false, fmt.Sprintf(
				"partition %d leader %d is not in ISR",
				partitionID,
				partition.Leader,
			), nil
		}
	}

	return true, "", nil
}

func (p *Provisioner) reconcileConfigs(
	ctx context.Context,
	desired DesiredTopic,
) error {
	actual, err := p.readConfigs(ctx, desired.Name)
	if err != nil {
		return err
	}

	changes := make([]kadm.AlterConfig, 0)

	keys := make([]string, 0, len(desired.Configs))
	for key := range desired.Configs {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	for _, key := range keys {
		wanted := desired.Configs[key]

		got, exists := actual[key]
		if exists && got == wanted {
			continue
		}

		changes = append(changes, kadm.AlterConfig{
			Op:    kadm.SetConfig,
			Name:  key,
			Value: kadm.StringPtr(wanted),
		})
	}

	if len(changes) == 0 {
		return nil
	}

	responses, err := p.admin.AlterTopicConfigs(
		ctx,
		changes,
		desired.Name,
	)

	if err != nil {
		return fmt.Errorf("alter topic configurations: %w", err)
	}

	found := false

	for _, response := range responses {
		if response.Name != desired.Name {
			continue
		}

		found = true

		if response.Err != nil {
			return fmt.Errorf(
				"alter configuration for topic %s: %w",
				desired.Name,
				response.Err,
			)
		}
	}

	if !found {
		return fmt.Errorf(
			"Kafka returned no configuration alteration response for %s",
			desired.Name,
		)
	}

	fmt.Printf(
		"updated topic configuration topic=%s keys=%d\n",
		desired.Name,
		len(changes),
	)

	return nil
}

// verifyConfigs waits until Kafka reports every desired configuration value.
// A mismatch is retried until configWaitTimeout because configuration updates
// propagate asynchronously from the controller to the brokers; only a value
// that is still wrong after the wait is reported as drift.
func (p *Provisioner) verifyConfigs(
	ctx context.Context,
	desired DesiredTopic,
) error {
	waitCtx, cancel := context.WithTimeout(ctx, configWaitTimeout)
	defer cancel()

	delay := initialRetryDelay
	var lastErr error

	for {
		actual, err := p.readConfigs(waitCtx, desired.Name)
		if err == nil {
			lastErr = configDrift(desired, actual)
			if lastErr == nil {
				return nil
			}
		} else {
			if waitCtx.Err() == nil && !isRetryable(err) {
				return err
			}
			lastErr = err
		}

		if err := sleepContext(waitCtx, delay); err != nil {
			if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
				return fmt.Errorf(
					"topic %s configuration did not converge within %s: %w",
					desired.Name,
					configWaitTimeout,
					lastErr,
				)
			}

			return err
		}

		delay *= 2
		if delay > maxRetryDelay {
			delay = maxRetryDelay
		}
	}
}

// configDrift returns the first desired configuration that Kafka does not
// report with the desired value, or nil when everything matches.
func configDrift(desired DesiredTopic, actual map[string]string) error {
	keys := make([]string, 0, len(desired.Configs))
	for key := range desired.Configs {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	for _, key := range keys {
		wanted := desired.Configs[key]

		got, exists := actual[key]
		if !exists {
			return fmt.Errorf(
				"configuration %s missing for topic %s",
				key,
				desired.Name,
			)
		}

		if got != wanted {
			return fmt.Errorf(
				"configuration drift for %s: %s desired=%q actual=%q",
				desired.Name,
				key,
				wanted,
				got,
			)
		}
	}

	return nil
}

func (p *Provisioner) readConfigs(
	ctx context.Context,
	topic string,
) (map[string]string, error) {
	if p.configReader == nil {
		return nil, errors.New("Kafka topic configuration reader is not initialized")
	}

	resources, err := p.configReader.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		return nil, fmt.Errorf(
			"describe configurations for %s: %w",
			topic,
			err,
		)
	}

	for _, resource := range resources {
		if resource.Name != topic {
			continue
		}

		if resource.Err != nil {
			return nil, fmt.Errorf(
				"describe configurations for %s: %w",
				topic,
				resource.Err,
			)
		}

		result := make(map[string]string, len(resource.Configs))

		for _, config := range resource.Configs {
			result[config.Key] = config.MaybeValue()
		}

		return result, nil
	}

	return nil, fmt.Errorf(
		"Kafka returned no configuration resource for topic %s",
		topic,
	)
}

func containsBroker(brokers []int32, target int32) bool {
	for _, broker := range brokers {
		if broker == target {
			return true
		}
	}

	return false
}

func sleepContext(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func isKafkaError(err error, target *kerr.Error) bool {
	if err == nil || target == nil {
		return false
	}

	var kafkaErr *kerr.Error

	return errors.As(err, &kafkaErr) &&
		kafkaErr.Code == target.Code
}

func isRetryable(err error) bool {
	if err == nil {
		return false
	}

	// Authentication and authorization failures cannot be fixed by retrying.
	var authErr *kadm.AuthError
	if errors.As(err, &authErr) {
		return false
	}

	var kafkaErr *kerr.Error
	if errors.As(err, &kafkaErr) {
		return kafkaErr.Retriable
	}

	// Transport and temporary request failures can recover.
	return true
}

func (p *Provisioner) ensureTopicPartitions(
	ctx context.Context,
	desired DesiredTopic,
	existing kadm.TopicDetail,
) error {
	if p == nil || p.partitionAdmin == nil {
		return errors.New("Kafka topic partition admin is not initialized")
	}
	if ctx == nil {
		return errors.New("context cannot be nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	current, err := validateExistingTopicForExpansion(existing, desired)
	if err != nil {
		return err
	}

	target := int(desired.Partitions)
	if current == target {
		return nil
	}

	responses, requestErr := p.partitionAdmin.UpdatePartitions(
		ctx,
		target,
		desired.Name,
	)
	if requestErr != nil {
		return p.resolvePartitionUpdateFailure(
			ctx,
			desired,
			requestErr,
		)
	}

	response, exists := responses[desired.Name]
	if !exists {
		return p.resolvePartitionUpdateFailure(
			ctx,
			desired,
			fmt.Errorf("Kafka returned no partition expansion response for %s", desired.Name),
		)
	}
	if response.Err != nil {
		return p.resolvePartitionUpdateFailure(
			ctx,
			desired,
			fmt.Errorf("Kafka rejected partition expansion: %w", response.Err),
		)
	}

	fmt.Printf(
		"requested topic partition expansion topic=%s previous=%d desired=%d\n",
		desired.Name,
		current,
		target,
	)
	return nil
}

// validateExistingTopicForExpansion checks the irreversible operation's
// preconditions before asking Kafka to add partitions. In particular, Kafka's
// partition-count API does not change replication assignments for existing
// partitions, so an RF mismatch must be rejected before expansion.
func validateExistingTopicForExpansion(
	existing kadm.TopicDetail,
	desired DesiredTopic,
) (int, error) {
	if existing.Err != nil {
		return 0, fmt.Errorf("read existing topic metadata: %w", existing.Err)
	}

	current := len(existing.Partitions)
	target := int(desired.Partitions)
	if current == 0 {
		return 0, errors.New("existing topic metadata contains no partitions")
	}
	if current > target {
		return 0, fmt.Errorf(
			"partition drift: desired=%d actual=%d; Kafka partitions cannot be reduced automatically",
			target,
			current,
		)
	}

	for partitionID := 0; partitionID < current; partitionID++ {
		partition, found := existing.Partitions[int32(partitionID)]
		if !found {
			return 0, fmt.Errorf(
				"existing topic metadata is incomplete: partition %d is missing",
				partitionID,
			)
		}
		if partition.Err != nil {
			return 0, fmt.Errorf(
				"read existing partition %d metadata: %w",
				partitionID,
				partition.Err,
			)
		}
		if len(partition.Replicas) != int(desired.ReplicationFactor) {
			return 0, fmt.Errorf(
				"partition %d replica drift: desired=%d actual=%d; refusing partition expansion",
				partitionID,
				desired.ReplicationFactor,
				len(partition.Replicas),
			)
		}
	}

	return current, nil
}

// resolvePartitionUpdateFailure handles ambiguous outcomes: Kafka may have
// applied the update even when the client did not receive a successful reply.
func (p *Provisioner) resolvePartitionUpdateFailure(
	ctx context.Context,
	desired DesiredTopic,
	cause error,
) error {
	latest, err := p.partitionAdmin.ListTopics(ctx, desired.Name)
	if err != nil {
		return fmt.Errorf(
			"partition expansion for %s failed: %v; rechecking topic state failed: %w",
			desired.Name,
			cause,
			err,
		)
	}

	detail, found := latest[desired.Name]
	if !found {
		return fmt.Errorf(
			"partition expansion for %s failed: %w; topic was absent during state verification",
			desired.Name,
			cause,
		)
	}

	current, stateErr := validateExistingTopicForExpansion(detail, desired)
	if stateErr != nil {
		return fmt.Errorf(
			"partition expansion for %s failed: %v; observed topic state is invalid: %w",
			desired.Name,
			cause,
			stateErr,
		)
	}

	if current == int(desired.Partitions) {
		fmt.Printf(
			"topic partition expansion confirmed after ambiguous response topic=%s partitions=%d\n",
			desired.Name,
			current,
		)
		return nil
	}

	return fmt.Errorf(
		"partition expansion for %s to %d was not confirmed; observed=%d: %w",
		desired.Name,
		desired.Partitions,
		current,
		cause,
	)
}
