# Observa Backend Architecture

This document describes the backend as currently implemented. Each section
names the code that enforces the described behaviour.

- [System context](#system-context)
- [Components](#components)
- [Event lifecycle](#event-lifecycle)
- [Read path](#read-path)
- [Delivery and durability guarantees](#delivery-and-durability-guarantees)
- [Identity and trust](#identity-and-trust)
- [Failure handling](#failure-handling)
- [Key design decisions](#key-design-decisions)
- [Known gaps](#known-gaps)

## System context

Client applications send one CloudEvent per HTTPS request. The backend accepts
it only after the exact request bytes are stored and the event is
acknowledged by Kafka. It then persists the event to two stores asynchronously:

- **Apache Iceberg** (Polaris REST catalog, data in RustFS): the durable,
  append-only record of every accepted event.
- **ClickHouse**: a normalized projection for analytical queries.

The read-only **query service** serves actor and session journeys and a
dashboard overview from the ClickHouse projection. Iceberg is not queried by any service in this
repository.

```mermaid
flowchart LR
    C[Client] -->|HTTPS :8443| E[Envoy]
    E -->|edge quota| RL[Envoy ratelimit + Redis edge]
    E --> I[Ingestion]
    I -->|tenant quota| RT[(Redis tenant)]
    I -->|PutObject| EV[(RustFS<br/>observa-raw-evidence)]
    I -->|produce, acks=all| K[(Kafka<br/>observa.events.v1)]
    K --> P[Processing consumer]
    P -->|REST + vended credentials| PO[Polaris]
    PO --> WH[(RustFS<br/>observa-warehouse)]
    P -->|Parquet data files| WH
    P -->|HTTP INSERT| CH[(ClickHouse)]
    P -->|permanent failures| DLQ[(Kafka<br/>observa.events.dlq.v1)]
    E -->|GET /api/v1/*| Q[Query service]
    Q -->|SELECT, readonly=2| CH
```

## Components

| Component | Runtime | Responsibility | Details |
|---|---|---|---|
| Envoy gateway | `envoyproxy/envoy:v1.35.0` | TLS, routing of `POST /v1/events`, `GET /api/v1/{actors,sessions}`, `GET /api/v1/dashboard/overview` and `/health/*`, CORS, shared edge rate limit | [deploy/gateway](../deploy/gateway/README.md) |
| Ingestion | Go, `services/ingestion` | Contract validation, tenant quota, raw-evidence storage, Kafka publication | [README](../services/ingestion/README.md) |
| Topic provisioner | Go, `services/ingestion/cmd/kafka-topic-provisioner` | Declarative Kafka topic reconciliation | [README](../services/ingestion/README.md#kafka-topic-provisioner) |
| Processing consumer | Go, `services/processing-consumer` | Kafka consumption, Iceberg and ClickHouse persistence, DLQ | [README](../services/processing-consumer/README.md) |
| Query service | Go, `services/observa-query-service` | Read-only actor and session journey and dashboard overview API over ClickHouse | [README](../services/observa-query-service/README.md) |
| Event contract | Go, `libs/eventcontract` | Single validation implementation used by both services | [README](../libs/eventcontract/README.md) |

Infrastructure (local versions in [deploy/local](../deploy/local/README.md)):
Kafka 4.3.1 (KRaft), Redis 7.4, RustFS 1.0.5, Apache Polaris 1.8.0 with
PostgreSQL 18.6, ClickHouse 26.8, and Vault 2.1.2 for Kafka SASL credentials
when SASL is enabled.

## Event lifecycle

```mermaid
sequenceDiagram
    participant C as Client
    participant E as Envoy
    participant I as Ingestion
    participant S as RustFS (evidence)
    participant K as Kafka
    participant P as Processing consumer
    participant IC as Iceberg
    participant CH as ClickHouse

    C->>E: POST /v1/events (application/cloudevents+json)
    E->>E: edge rate limit (fail closed)
    E->>I: forward
    I->>I: media type, size, contract validation
    I->>I: resolve tenant/source, tenant quota
    I->>S: store exact request bytes (Object Lock bucket)
    I->>K: produce record + trusted headers, wait for ack
    I-->>C: 202 Accepted {id, ingestion_id, received_at}
    K->>P: poll
    P->>P: re-validate contract, headers, key, evidence hash, ClickHouse constraints
    P->>IC: append batch (skip logical duplicates)
    P->>CH: insert batch (dedup token)
    P->>K: commit offset
```

The ingestion service returns `202` only after **both** the evidence object
and the Kafka record are acknowledged (`internal/ingestion/handler.go`).

## Read path

```mermaid
sequenceDiagram
    participant C as Client
    participant E as Envoy
    participant Q as Query service
    participant CH as ClickHouse

    C->>E: GET /api/v1/sessions/{id}/activities
    E->>E: remove caller X-Observa-Tenant, edge rate limit
    E->>Q: forward
    Q->>Q: trusted-peer check, resolve tenant
    Q->>Q: validate parameters and cursor, acquire query slot
    Q->>CH: parameterized SELECT with tenant predicate and per-query limits
    CH-->>Q: rows
    Q-->>C: 200 {data, pagination}
```

- **No actor or session tables.** An actor is a non-empty `user_id` and a
  session a non-empty `session_id`, both scoped by tenant. The service
  aggregates them from `observa.normalized_events` on each request.
- **Duplicates are removed in the query** (`LIMIT 1 BY dedup_key`,
  `uniqExact(dedup_key)`), so unmerged `ReplacingMergeTree` copies never appear
  twice. `FINAL` is not used.
- **Visibility.** An event is readable once the consumer's ClickHouse insert
  has succeeded. There is no snapshot across requests.
- **Bounded scans.** Tenant-wide reads (`/actors`, `/sessions`,
  `/dashboard/overview`) always apply a time window: 7 days by default, at
  most 31. Pagination is keyset-based;
  cursors are bound to the tenant and every filter.
- **Probes.** The local gateway exposes the service's `/health/live` and
  `/health/ready` as `/health/query/live` and `/health/query/ready`.

Endpoints, parameters, response fields and error codes are specified in the
[query service README](../services/observa-query-service/README.md#endpoints).

## Delivery and durability guarantees

| Stage | Guarantee | Enforced by |
|---|---|---|
| Client → ingestion | `202` means the raw bytes are stored and Kafka acknowledged the record. On `503` the client should retry with the same `id`. | `ingestion/handler.go` |
| Ingestion → Kafka | At-least-once: `acks=all`, idempotent producer, bounded delivery timeout. A timeout can leave the outcome unknown, so duplicates are possible. | `ingestion/internal/publisher` |
| Kafka → sinks | At-least-once. An offset is committed only after both sinks succeed, or after the DLQ acknowledges the record. Auto-commit is disabled. | `processing-consumer/internal/consumer` |
| Iceberg | Logical deduplication by `dedup_key` (hash of tenant, source, event source and event id) within a single writer. Not exactly-once across concurrent writers. | `icebergstore/writer.go` |
| ClickHouse | `ReplacingMergeTree` collapses duplicates eventually; insert deduplication tokens make identical retries idempotent within ClickHouse's window. | `clickhousestore/writer.go`, DDL |
| Across sinks | No transaction. Iceberg is written first; if ClickHouse fails the batch is replayed, and Iceberg's deduplication absorbs the repeat. | `dual_sink_processor.go` |
| ClickHouse → query API | Each request reads the data committed at that moment; no snapshot across pages. Duplicates are removed at read time. | `observa-query-service/internal/store/clickhouse` |

**Ordering.** Kafka records are keyed by `tenant:source[:session]`, so events of
one session stay in one partition. The consumer processes each partition in
offset order.

## Identity and trust

- **Tenant identity never comes from the event payload.** The contract has no
  tenant field.
- **Production:** identity comes from the `X-Observa-Tenant` and
  `X-Observa-Source` headers. These must be set from validated JWT claims at
  the gateway. The SecurityPolicy template maps the `tenant_id` and `source_id`
  claims to those headers.
- **Local development:** ingestion runs with
  `development.allow_unauthenticated=true` (allowed only when
  `environment=development`) and uses a fixed configured tenant and source.
- **Query service:** reads are authorized by tenant alone; no source identity
  is used. On the query routes Envoy removes any caller-supplied
  `X-Observa-Tenant` before authentication, so the tenant can only come from
  the validated JWT. The service honours the header only from peers in
  `security.trusted_proxy_cidrs` (others get `403`), binds it as a typed
  parameter in every statement, and connects to ClickHouse as `observa_query`,
  which has `SELECT` on `observa.normalized_events` only. Locally it uses the
  same `development.allow_unauthenticated` mode as ingestion, scoped to
  `tenant-local-test`.
- **Ingestion → consumer:** ingestion attaches identity to the Kafka record as
  `observa_*` headers. The consumer trusts these headers but cross-checks them
  against the record key, and checks the evidence SHA-256 and size against the
  record value. Topic write access must therefore be restricted to ingestion.
- **Secrets:** configuration files only name the environment variable that
  holds each secret. Kafka SASL credentials can come from Vault KV v2. Outside
  `development`, credential-bearing endpoints must use HTTPS and Vault TLS
  verification cannot be disabled.

## Failure handling

The processing consumer classifies every failure. The classification decides
whether offsets are committed:

| Class | Examples | Behaviour |
|---|---|---|
| Permanent (record-specific) | Contract violation, invalid UTF-8, key/header mismatch, evidence hash mismatch, timestamp outside ClickHouse `DateTime64(9)` range | Record is published to the DLQ, then its offset is committed |
| Transient | Network errors, timeouts, 5xx, throttling, commit conflicts | Retried with backoff; when retries are exhausted the consumer stops **without** committing |
| Fatal | Authentication/authorization failures, missing table, incompatible schema, ClickHouse HTTP 4xx | The consumer stops immediately without committing |

A transient outage never routes healthy records to the DLQ. Each processing
attempt, DLQ publication and offset commit has a deadline. Startup rejects
retry settings whose worst case exceeds the Kafka rebalance timeout or the
shutdown timeout.

The query service does not retry. It maps each failure to a status the client
can act on, and never returns ClickHouse error text:

| Condition | Response |
|---|---|
| No free query slot within `queue_timeout` | `429 too_many_requests`, `Retry-After: 1` |
| ClickHouse memory, rows-read or response-size limit | `400 query_too_broad` |
| Query exceeds `query_timeout` | `504 query_timeout` |
| ClickHouse unreachable | `503 dependency_unavailable` |

## Key design decisions

| Decision | Reason | Where |
|---|---|---|
| Store the raw request before publishing | Keeps an immutable, hash-verifiable copy of exactly what the producer sent | `ingestion/internal/evidence` |
| One shared contract library | Ingestion and consumer validate with identical rules | `libs/eventcontract` |
| Kafka key `tenant:source[:session]` | Per-session ordering without hot single-tenant keys | `ingestion/internal/publisher` |
| Trusted identity in record headers, not payload | Producers cannot claim another tenant | `publisher.go`, `consumer/processor.go` |
| Iceberg as the system of record, ClickHouse as a projection | Durable history in open format; fast analytics separately | `consumer/dual_sink_processor.go` |
| Pre-validate all sink constraints before any write | Prevents one sink accepting a record the other rejects | `DualSinkProcessor.ValidateRecord` |
| Deduplicate Iceberg by logical key, not Kafka offset | Offsets are not stable across topic recreation or cluster failover | `icebergstore/writer.go` |
| Declarative topic catalogue | Topics and their configs are reviewed as code; drift is detected | `deploy/local/kafka/topics.yaml`, provisioner |
| Polaris vends scoped storage credentials | The consumer holds no long-lived object-storage keys | `deploy/local/polaris/setup-catalog.sh` |
| Reconstruct actors and sessions from event rows at read time | No second write path or schema change; the ClickHouse projection stays the only read model | `observa-query-service/internal/store/clickhouse/queries.go` |
| Keyset pagination with filter-bound cursors | Stable paging without `OFFSET` scans; a reused or edited cursor cannot widen a query | `observa-query-service/internal/domain/pagination.go` |
| Separate read-only ClickHouse account | The query service cannot write or read any other table | `deploy/local/clickhouse/users.d/observa-query.xml` |

## Known gaps

These are implementation facts, not plans.

1. **Query reads do not prune by time.** `event_time` is not in the
   ClickHouse sorting key, so every query reads all of the tenant's rows.
   Large tenants need a projection or a time-ordered table. See the
   [query service limitations](../services/observa-query-service/README.md#known-limitations).
2. **JWT authentication is disabled locally.** The `jwt_authn` filter in
   `deploy/gateway/envoy.yaml` is commented out, for both the ingestion and the
   query routes. The Kubernetes templates are not applied by any tooling in
   this repository.
3. **No DLQ redrive tooling.** Records in `observa.events.dlq.v1` keep their
   original key, value and headers, plus failure metadata, but nothing replays
   them.
4. **Iceberg maintenance is external.** Nothing compacts files or expires
   snapshots. The per-batch deduplication scan reads more data as the table
   grows.
5. **Duplicate resolution differs between sinks.** Iceberg keeps the first copy
   of a re-sent event; ClickHouse keeps the copy with the latest `received_at`.
6. **Kafka key whitespace.** Ingestion builds the key from `session_id`
   unchanged; the consumer trims whitespace before comparing. A `session_id`
   with surrounding whitespace is rejected to the DLQ.
7. **The local end-to-end flow has not been runtime-verified.** See
   [deploy/local](../deploy/local/README.md#verification-status).
8. **Query health is not routed in Kubernetes.**
   `deploy/gateway/health-route.yaml.tmpl` sends `/health/` to ingestion only;
   only the local Envoy routes `/health/query/` to the query service.
