# High-Level Design

## Components

- **Envoy Gateway** terminates TLS, validates JWTs for `/v1/*` APIs, maps trusted identity
  claims to headers, and invokes the shared edge rate-limit service.
- **Ingestion service** exposes the HTTP API, validates the event profile, applies a tenant quota,
  persists the exact request bytes to the immutable RustFS raw-evidence bucket, and publishes the
  original bytes plus a trusted evidence reference to Kafka.
- **Edge rate-limit service** serves Envoy's external rate-limit API and stores coarse counters in
  `redis-edge`.
- **Tenant quota** is implemented in the Go process through a Redis-backed fixed-window counter
  stored in `redis-tenant`.
- **Kafka** receives accepted event records.
- **Processing consumer service** joins a Kafka consumer group, validates accepted events, and persists normalized event evidence to Iceberg and ClickHouse before committing Kafka offsets when dual-sink mode is enabled.
- **Query API service** serves tenant-scoped application activity, user activity, session timelines, and event detail from ClickHouse. It is a separate read-only service and does not participate in Kafka consumption or writes.
- **Kafka topic provisioner** reconciles topic definitions from the YAML catalogue before the
  Compose ingestion container starts.
- **Vault** supplies Kafka SASL credentials only when `vault.enabled` is true.

The local Compose services and dependencies are defined in `deploy/local/docker-compose.yml`.
The ingestion executable and wiring are in `services/ingestion/cmd/ingestion/main.go` and
`services/ingestion/internal/platform/bootstrap/build.go`.

## Request flow

```mermaid
sequenceDiagram
  participant C as Client
  participant E as Envoy
  participant R as Edge rate-limit service
  participant I as Ingestion
  participant T as redis-tenant
  participant S as RustFS raw evidence
  participant K as Kafka
  participant P as Processing consumer
  participant L as Iceberg/Parquet
  participant H as ClickHouse
  participant Q as Query API
  C->>E: HTTPS POST /v1/events + JWT
  E->>E: Verify JWT and map tenant/source claims
  E->>R: Check shared edge quota
  R-->>E: Allow / deny
  E->>I: Forward event + trusted identity headers
  I->>I: Check media type, body size, CloudEvents profile
  I->>T: Increment tenant fixed-window counter
  T-->>I: Counter result
  I->>S: Put exact request bytes (unique immutable object)
  S-->>I: Bucket/key/version ID/SHA-256/size
  I->>K: Produce original bytes + evidence reference headers
  K-->>I: Delivery acknowledgement
  I-->>C: 202 Accepted
  K-->>P: Consumer-group fetch (independent of HTTP request)
  P->>P: Validate CloudEvent and trusted Kafka metadata
  P->>L: Idempotently append raw evidence and provenance
  L-->>P: Iceberg snapshot committed
  P->>H: Insert normalized event batch (stable insert token)
  H-->>P: ClickHouse insert acknowledged
  P->>K: Commit source offset only after both sinks succeed
  C->>E: HTTPS GET /v1/... + JWT
  E->>E: Verify JWT and map tenant claim
  E->>Q: Forward verified tenant identity
  Q->>H: Tenant-scoped logical-event query
  H-->>Q: Deduplicated normalized rows
  Q-->>C: Activity page / event detail
```

This sequence depicts `deploy/gateway/envoy.yaml`,
`services/ingestion/internal/ingestion/handler.go`, `services/ingestion/internal/evidence/s3.go`,
`services/ingestion/internal/ratelimit/limiter.go`, and
`services/ingestion/internal/publisher/publisher.go`, and the read path in
`services/query-api/internal`.

## Trust and isolation

The producer event does not carry tenant identity as a trusted field. Envoy verifies JWT claims
and forwards `tenant_id` and `source_id` as `X-Observa-Tenant` and `X-Observa-Source`
(`deploy/gateway/envoy.yaml:58-62`). The handler requires both in authenticated mode
(`services/ingestion/internal/ingestion/handler.go:103-116`). Tenant quota keys contain a
SHA-256 digest of the tenant ID, not the raw identifier
(`services/ingestion/internal/ratelimit/limiter.go:119-123`).

## Failure behavior

The edge Envoy HTTP filter has `failure_mode_deny: true`
(`deploy/gateway/envoy.yaml:68-77`). Tenant Redis must pass a startup ping, and runtime quota
errors are returned to the handler; the handler maps them to `503`
(`services/ingestion/internal/ratelimit/limiter.go:91-99`, `108-134`;
`services/ingestion/internal/ingestion/handler.go:118-136`). RustFS persistence failure maps to `503 evidence_persistence_failed`; Kafka publication failure or
unconfirmed delivery maps to `503 publication_unconfirmed`
(`services/ingestion/internal/ingestion/handler.go:154-159`).

## Processing consumer and Iceberg boundary

`services/processing-consumer` is an independent Go module and runtime. It uses franz-go consumer
groups, cooperative sticky assignment, disabled auto-commit, bounded fetch settings, and explicit
rebalance barriers. The Iceberg processor reuses the existing CloudEvents and trusted Kafka metadata
validation, stores exact event bytes plus trusted provenance in Parquet-backed Iceberg, and in
dual-sink mode also writes a normalized analytical projection to ClickHouse. Kafka offsets are
committed only after both configured sinks succeed. Apache Polaris provides the REST catalog,
PostgreSQL persists catalog metadata, and RustFS provides S3-compatible object storage. The existing
validator-only dry-run path remains available when durable sinks are disabled. The snapshot-summary
checkpoint protocol is single-writer and must not be scaled horizontally yet. See the
[processing consumer LLD](processing-consumer-lld.md), [Iceberg storage LLD](iceberg-storage.md),
and [ADR-010](../decisions/ADR-010-processing-consumer-runtime.md).

## Read path

The separate `services/query-api` service reads the existing ClickHouse `observa.normalized_events`
projection. It exposes Application Activity, User Activity, Session Timeline, and Event Detail.
All `/v1/*` routes are JWT-protected at Envoy. The verified tenant claim is forwarded as
`X-Observa-Tenant`; every repository query applies this tenant predicate before logical-event
aggregation. Reads deduplicate physical retry rows by grouping `(tenant_id, dedup_key)` and selecting the latest
complete row tuple with `argMax(tuple(...), version)`. Application/user activity uses descending
keyset pagination over `(event_time, dedup_key)`; session timelines use ascending order. See [Read Path HLD](read-path-hld.md) and
[ClickHouse Read Path LLD](read-path-clickhouse-lld.md).

## Out of Scope (Deferred)

- Iceberg-to-ClickHouse rebuild/reconciliation pipeline (the live dual-write projection is implemented)
- Full-text Event Search, multi-event investigation/correlation workflows, and Historical Analytics rollups
- OpenTelemetry tracing
- Prometheus metrics
