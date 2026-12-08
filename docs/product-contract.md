# Observa Product Contract

## Current implemented boundary

The repository implements an ingestion path and a downstream persistence path. A producer submits
one CloudEvents 1.0 structured JSON event. Envoy authenticates the request and forwards trusted
tenant/source identity. Ingestion validates the Observa v1 profile, applies a tenant-specific Redis
quota, stores the exact request bytes in the versioned RustFS raw-evidence bucket, and publishes
the unchanged event plus trusted evidence metadata to Kafka.

The independent processing consumer validates the Kafka record and trusted metadata. In the local
Compose configuration it writes the raw event/provenance to Iceberg first, then writes a normalized
projection to ClickHouse. It commits source Kafka offsets only after both configured sinks succeed,
or after the DLQ broker acknowledges handoff of a permanent or exhausted failure. See [event
contract](architecture/event-contract.md), [API](reference/api.md), [high-level
design](architecture/hld.md), and [processing consumer LLD](architecture/processing-consumer-lld.md).

`202 Accepted` is the ingestion acceptance boundary: raw evidence has been stored and Kafka has
confirmed publication. It does not mean that Iceberg or ClickHouse processing has completed or that
the event is query-visible.

## Event categories and views

The accepted CloudEvents `type` values are `com.observa.user_action`,
`com.observa.business_state`, and `com.observa.technical_signal`. The validator accepts a
syntactic `data.event_name`; it does not maintain an event-name registry.

The payload may carry optional `context.user_id`, `business_application_id`, `session_id`,
`request_id`, `trace_id`, and `span_id` fields. Their presence is not guaranteed by the validator.
The new read path exposes records for which these identifiers are present; it does not synthesize
missing context or infer relationships that are absent from the event data.

## Read capabilities

The ClickHouse serving projection currently supports four tenant-scoped read APIs:

- **Application Activity** filters by `business_application_id`.
- **User Activity** filters by `user_id`.
- **Session Timeline** filters by `session_id`.
- **Event Detail** returns one logical event and its original CloudEvents JSON; a `source` filter is
  required when the event ID is ambiguous within the tenant.

These are record retrieval views over identifiers present in the event. Event Search, investigation
correlation across multiple records, and historical aggregate analytics are not part of this increment.

## Trust boundary

In authenticated gateway mode, tenant and source identities are obtained from JWT claims mapped by
Envoy to `X-Observa-Tenant` and `X-Observa-Source`. The event payload is not the source of trusted
tenant identity. The handler validates the event before applying the tenant quota. The ingestion
listener must remain reachable only through the trusted gateway/network path when those headers
are used as authenticated identity.

## Current guarantees

- One event per HTTP request using CloudEvents 1.0 structured JSON.
- Strict Observa event envelope/profile validation and a configured request-body limit.
- Tenant quota through a Redis fixed-window counter.
- Byte-for-byte raw request evidence persisted before Kafka publication, with object version,
  SHA-256 digest, and byte size referenced in trusted Kafka headers.
- Kafka publication of original request bytes with trusted tenant/source and ingestion metadata.
- `202 Accepted` only after raw evidence persistence and broker delivery confirmation.
- Independent processing with trusted metadata validation, bounded retries, and acknowledged DLQ
  handoff.
- Iceberg raw-event history with logical-event deduplication and snapshot-summary checkpoint
  recovery.
- Tenant-scoped ClickHouse read API for application activity, user activity, session timelines, and
  event detail, using a logical deduplicated projection and keyset pagination.
- ClickHouse normalized projection in the current dual-sink mode; the source offset is committed
  only after both Iceberg and ClickHouse succeed.
- At-least-once delivery with idempotency controls; no cross-system exactly-once transaction.

## Deferred product capabilities

- Full-text Event Search and arbitrary attribute search.
- Multi-event investigation graph/correlation workflows and incident grouping, severity, lifecycle,
  or root-cause analysis.
- Historical aggregate analytics, rollups, and dashboards.
- User-facing timeline/application journey UI and semantic journey construction beyond the identifiers
  present in accepted events.
- Automated Iceberg-to-ClickHouse rebuild/reconciliation and repair worker.
- Operator-facing DLQ replay/redrive command and authorization workflow.
- Distributed Iceberg writer fencing and horizontal consumer scaling.
- OpenTelemetry tracing, Prometheus metrics, and production observability dashboards.

The payload fields remain optional inputs: records with missing user, application, or session IDs
will not appear in the corresponding filtered views. The implemented APIs expose stored event
records; they do not infer missing context or construct semantic journeys. An automated
Iceberg-to-ClickHouse rebuild/reconciliation pipeline is not implemented.
