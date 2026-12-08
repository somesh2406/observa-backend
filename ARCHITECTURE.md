# Observa Architecture

## System context

Observa ingests application events from banking and fintech producer applications. The runtime
accepts one CloudEvents 1.0 structured JSON event per HTTP request, validates the Observa v1
profile, derives trusted tenant/source identity from the authenticated gateway path, preserves the
original request bytes as raw evidence, and publishes the event to Kafka. A separate processing
consumer validates the accepted Kafka record and persists it to Iceberg and, when configured,
ClickHouse.

Terms such as tenant, source, event, category, and partition are defined in the
[glossary](docs/reference/glossary.md).

## Component boundaries

The local runtime composition is defined by `deploy/local/docker-compose.yml` and
`deploy/gateway/envoy.yaml`.

```mermaid
flowchart LR
  Client --> Envoy
  Envoy --> RateLimit[External rate-limit service]
  RateLimit --> EdgeRedis[redis-edge]
  Envoy --> Ingestion[Ingestion HTTP service]
  Ingestion --> TenantRedis[redis-tenant]
  Ingestion --> RawEvidence[RustFS raw-evidence bucket]
  Ingestion --> Kafka
  Kafka --> Consumer[Processing consumer group]
  Consumer --> Polaris[Apache Polaris REST catalog]
  Polaris --> Iceberg[Iceberg / Parquet in RustFS warehouse]
  Consumer --> ClickHouse[ClickHouse normalized_events]
  Consumer --> DLQ[Kafka DLQ topic]
  Provisioner[Kafka topic provisioner] --> Kafka
  Vault[Vault KV v2, when enabled] --> Ingestion
  Vault --> Consumer
  PolarisDB[PostgreSQL catalog metadata] --> Polaris
```

## Ingestion request lifecycle

1. A client sends `POST /v1/events` over HTTPS to Envoy.
2. Envoy validates the JWT against the configured issuer, audience, and remote JWKS.
3. Envoy maps verified `tenant_id` and `source_id` claims to `X-Observa-Tenant` and
   `X-Observa-Source`; the plain-Envoy configuration does not forward the bearer token.
4. Envoy applies the shared edge rate limit through its external rate-limit service backed by
   `redis-edge`.
5. Ingestion requires `Content-Type: application/cloudevents+json`, enforces the configured body
   limit, parses one JSON value, and validates the Observa event contract.
6. In authenticated mode, ingestion requires the trusted tenant/source headers.
7. Ingestion applies the tenant-specific Redis quota using `redis-tenant`. Limiter errors fail
   closed with `503`; exhausted quotas return `429`.
8. Ingestion generates an ingestion ID and received timestamp and stores the exact request bytes in
   the versioned RustFS raw-evidence bucket.
9. Ingestion publishes the unchanged event bytes to Kafka with trusted identity, ingestion, and
   versioned evidence-reference metadata in record headers.
10. Ingestion returns `202` only after evidence persistence and Kafka delivery confirmation.

An evidence write failure prevents Kafka publication. A Kafka delivery failure after evidence
persistence can leave an unreferenced raw object; no cross-system transaction or automated orphan
reconciliation is implemented.

## Processing lifecycle and acknowledgement boundary

The independent `services/processing-consumer` joins `observa-processing-v1` and consumes
`observa.events.v1`. It validates the CloudEvents value and trusted Kafka metadata, checks any raw-
evidence reference against the Kafka value, and uses the configured durable processor.

In the local Compose configuration, dual-sink processing is enabled:

1. The consumer groups records by fetched partition and validates the batch.
2. Iceberg is written first through the Polaris REST catalog, using RustFS for table data and
   metadata. Logical identity is trusted tenant/source plus CloudEvents `source` and `id`.
3. ClickHouse receives the normalized projection for the same batch.
4. The source Kafka offsets are committed only after both sink writes succeed.
5. Transient failures receive bounded retries. Permanent failures and exhausted transient failures
   are sent to `observa.events.dlq.v1`; the source offset advances only after Kafka acknowledges the
   DLQ record.

This is at-least-once processing with idempotency protections, not a distributed transaction or an
exactly-once guarantee. ClickHouse's insert deduplication token is batch-stable, but its physical
insert deduplication window is bounded. Queries requiring one logical row must use the documented
logical projection based on `(tenant_id, dedup_key)`.

The standalone `configs/processing.local.json` remains validator-only dry-run mode. The local
Compose environment overrides it to enable durable Iceberg and ClickHouse processing. The current
Iceberg snapshot-summary checkpoint merge is single-writer: run exactly one processing-consumer
replica. The repository does not yet implement distributed writer fencing or horizontal consumer
scaling.

## Tenant isolation and Kafka partitioning

The gateway obtains tenant and source identity from verified JWT claims and forwards them as
`X-Observa-Tenant` and `X-Observa-Source`. In authenticated mode the ingestion handler rejects
missing values. The tenant limiter hashes the tenant ID with SHA-256 before forming its Redis key.

Kafka record keys are `tenantID:sourceID` when no session ID is present and
`tenantID:sourceID:sessionID` when a session ID is present. Event ID is not part of the key. This
supports same-tenant/source/session partition affinity; it is not deduplication.

## Rate limiting and failure behavior

The local Compose topology has two independent Redis instances. `redis-edge` backs Envoy's shared
coarse rate limit; `redis-tenant` backs the Go tenant quota. Envoy's external rate-limit filter is
configured fail-closed. Tenant limiter startup and runtime errors also fail closed.

Ingestion readiness checks Kafka, tenant Redis, and the raw-evidence store's availability,
versioning, and default COMPLIANCE retention. The processing-consumer readiness checks Kafka and
the enabled durable sinks. Liveness is separate from dependency readiness.

## Storage boundaries

- **RustFS raw evidence bucket:** exact original HTTP request bytes, unique object key, version ID,
  SHA-256 and byte size. Local initialization enables versioning and COMPLIANCE Object Lock.
- **Iceberg canonical event history:** original event bytes and trusted Kafka provenance, stored as
  Parquet through the Polaris REST catalog. Iceberg snapshot metadata carries checkpoint state.
- **ClickHouse projection:** normalized analytical columns in `observa.normalized_events`, written
  after Iceberg in the current dual-sink processor. This is not a query API or rebuild service.
- **PostgreSQL:** Polaris catalog metadata; it is not the event store.

See the [raw evidence LLD](docs/architecture/raw-evidence-storage.md),
[Iceberg LLD](docs/architecture/iceberg-storage.md), and
[processing consumer LLD](docs/architecture/processing-consumer-lld.md).

## Deferred capabilities

- Automated Iceberg-to-ClickHouse reconciliation/rebuild and controlled repair worker.
- DLQ replay/redrive command and operator authorization workflow.
- Distributed writer fencing and horizontal consumer scaling.
- User timelines, application journeys, session reconstruction, incident views, and query APIs/UI.
- OpenTelemetry tracing, Prometheus metrics, and production observability dashboards.
