# ADR-010: Processing consumer runtime, acknowledgement boundary and DLQ handoff

- **Status:** Accepted
- **Date:** 2026-11-12

## Context

Ingestion publishes accepted CloudEvents to Kafka and receives broker delivery confirmation.
Downstream processing requires an independently scalable service with Kafka group membership,
partition rebalancing, controlled acknowledgement, and a clear durability boundary. The processing
service currently has a validation-only processor; the durable event sink is not yet implemented.

## Decision

1. Create `services/processing-consumer` as an independent Go module and executable. Reuse only
   shared libraries such as `libs/eventcontract`; do not import ingestion's `internal` packages.
2. Structure the service with a minimal CLI, `internal/platform/bootstrap` for application
   construction/lifecycle, a dedicated logger package, config, consumer, DLQ and health packages.
   This follows the separation pattern used by ingestion without coupling the two services.
3. Use franz-go consumer groups, cooperative sticky balancing, bounded fetch settings, explicit
   rebalance barriers, and disabled automatic offset commits.
4. Define a `Processor` interface. The runner refuses commit-enabled mode unless the processor
   declares successful processing durable.
5. Keep the shipped `ContractValidator` in `dry_run=true`. It validates the shared event contract
   and trusted ingestion metadata but does not commit offsets or publish DLQ records.
6. For a future durable processor, classify permanent errors separately from transient errors.
   Permanent errors go directly to the DLQ; transient errors are retried with bounded exponential
   backoff and go to the DLQ after attempts are exhausted.
7. Preserve the original record key, value and headers in the DLQ record, adding source topic,
   partition, offset, failure time, attempts, error type and error text as diagnostic headers.
8. Wait for Kafka acknowledgement of the DLQ publish before committing the source offset. If the
   DLQ publish fails, do not commit the source record and stop the consumer.
9. Accept at-least-once DLQ handoff rather than claiming atomicity. If the DLQ publish succeeds and
   the source commit fails, a replay can create a duplicate DLQ record. DLQ consumers deduplicate
   using original topic, partition and offset.
10. Provision topics through the existing Kafka topic catalogue. Kafka consumer groups are created
    automatically when a consumer joins; they are not provisioned as topics.
11. Deploy the consumer independently in local Compose on the private application network, with
    liveness and Kafka-readiness endpoints.

## Alternatives considered

- **Commit after validation:** rejected; it acknowledges and loses the only copy before a durable
  sink exists.
- **Auto-commit:** rejected; it decouples acknowledgement from application processing.
- **Commit source before DLQ publish:** rejected; a DLQ broker failure could lose the failed event.
- **Claim exactly-once DLQ handoff:** rejected; source offset commit and DLQ publish are not one
  transaction in this implementation.
- **Run consumer inside ingestion:** rejected; it couples HTTP acceptance lifecycle to downstream
  processing and prevents independent scaling/failure isolation.
- **Provision consumer groups:** rejected; Kafka creates group metadata when consumers join.

## Consequences

- Local dry-run validates events and lifecycle but intentionally does not exercise DLQ publication
  or source offset commits.
- DLQ code is wired and covered by unit tests, but becomes active only when a durable processor is
  installed and dry-run is disabled.
- The durable sink must be idempotent because replay after a write-before-commit crash is expected.
- DLQ consumers must deduplicate using source topic/partition/offset.
- Local Kafka cannot prove production replication, multi-partition load or broker-failure behavior.


## Implementation follow-up — Iceberg and ClickHouse dual-sink processing

The original decision above records the validation-only baseline at the time ADR-010 was accepted.
The subsequent implementation added `IcebergProcessor`, then `DualSinkProcessor` and the ClickHouse
writer. The standalone config remains validator-only dry-run; the integrated Compose deployment
enables Iceberg and ClickHouse. In that mode the consumer writes Iceberg first, ClickHouse second,
and commits source offsets only after both sinks succeed. The existing bounded retry and
acknowledged DLQ path is active for permanent or exhausted failures; a DLQ publish must be
acknowledged before the source offset advances. The Iceberg snapshot-summary checkpoint merge is
single-writer, so the local deployment must keep one processing-consumer replica. See the
[processing consumer LLD](../architecture/processing-consumer-lld.md),
[Iceberg storage LLD](../architecture/iceberg-storage.md), and
[ClickHouse implementation notes](../../services/processing-consumer/README.md#clickhouse-dual-sink-projection).
