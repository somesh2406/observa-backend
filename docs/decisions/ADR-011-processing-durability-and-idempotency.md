# ADR-011: Processing durability boundary and idempotency

- **Status:** Accepted; implemented with an explicit dual-sink acknowledgement boundary
- **Scope:** Kafka processing consumer, canonical event history, and normalized analytical projection

## Context

The original processing-consumer baseline validated CloudEvents and trusted ingestion metadata
without a durable sink. Committing offsets after validation alone would risk acknowledging records
without preserving them. Iceberg and ClickHouse do not share an ordinary atomic transaction, and
Kafka offset commits are not atomic with either storage system.

## Decision

- Iceberg is the canonical raw-event history.
- ClickHouse is a normalized analytical projection derived from the same accepted Kafka records.
- The current implementation writes Iceberg first and ClickHouse second when dual-sink mode is
  enabled. The source Kafka offset is committed only after both configured sink writes succeed.
  This is stricter than the original target of allowing canonical Iceberg acceptance to proceed
  independently of ClickHouse projection availability.
- ClickHouse-only processing is rejected. Iceberg must be enabled whenever ClickHouse is enabled.
- Event identity is tenant/source scoped and includes CloudEvents `source` and `id`; Kafka partition
  keys are not logical event identity.
- Iceberg persists logical deduplication state and Kafka topic/partition checkpoint information in
  snapshot metadata. This supports recovery when Iceberg commits but the Kafka offset commit does
  not complete.
- ClickHouse writes use a stable insert-deduplication token derived from Kafka batch coordinates
  and a stable logical `dedup_key`. The physical insert-deduplication window is bounded; logical
  analytical queries must collapse retry versions by `(tenant_id, dedup_key)`.
- Transient processing failures receive bounded retries. Permanent failures and exhausted transient
  failures are handed to the Kafka DLQ. The source offset advances only after the DLQ broker
  acknowledges the handoff.
- The current Iceberg snapshot-summary checkpoint merge is single-writer. The supported runtime
  topology is one active processing-consumer replica until distributed fencing is implemented.
- The system provides at-least-once delivery with idempotency protections, not a distributed
  exactly-once transaction.

## Consequences

- A ClickHouse outage can block successful dual-sink processing even after Iceberg has committed.
  The record is retried; after retry exhaustion it is handed to DLQ, and an authorized replay/repair
  workflow is still required to restore the projection.
- A crash after Iceberg commit but before ClickHouse success or Kafka offset commit causes replay.
  Iceberg checkpoint/deduplication prevents a second canonical append, while ClickHouse is retried.
- A ClickHouse insert accepted by the server but followed by a lost response may be retried. Stable
  batch tokens suppress duplicate blocks within ClickHouse's configured deduplication window;
  queries must still use logical deduplication for correctness beyond that window.
- There is no atomic transaction across Iceberg, ClickHouse, and Kafka offsets.
- The repository contains deterministic failure-injection tests and unit/integration test paths;
  these do not establish production throughput, multi-replica safety, or automated reconciliation.

## Deferred implementation

The repository does not include an automated Iceberg-to-ClickHouse rebuild/reconciliation worker,
a DLQ redrive CLI, distributed writer fencing, horizontal consumer scaling, or projection-lag
monitoring. The operator-controlled recovery design is documented in
[processing-consumer reconciliation and DLQ redrive](../operations/processing-consumer-reconciliation-and-dlq-redrive.md).
See the [processing consumer LLD](../architecture/processing-consumer-lld.md),
[Iceberg storage LLD](../architecture/iceberg-storage.md), and
[ClickHouse implementation notes](../../services/processing-consumer/README.md#clickhouse-dual-sink-projection).
