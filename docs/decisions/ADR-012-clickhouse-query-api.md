# ADR-012: Separate tenant-scoped ClickHouse Query API

- Status: Accepted
- Date: 2026-11-18

## Context

Observa now persists a normalized analytical projection in ClickHouse as part of the existing
Iceberg/ClickHouse dual-sink processing boundary. Application activity, user activity, session
timelines, and event detail require read APIs, but adding query handlers to ingestion or the Kafka
processing consumer would couple unrelated lifecycles and expose storage concerns to write paths.

The current ClickHouse table is a `ReplacingMergeTree(version)`. Duplicate physical rows can exist
until background merges complete, and the writer's deduplication key is the stable logical identity.

## Decision

Add an independent read-only Go `services/query-api` module and runtime. It reads the existing
`observa.normalized_events` table over ClickHouse HTTP. It does not consume Kafka, mutate ClickHouse,
or read Iceberg directly.

The service is private to the Compose network and is routed through Envoy. Envoy validates JWTs for
all `/v1/*` APIs and maps the verified `tenant_id` claim to `X-Observa-Tenant`. The query API
requires that header. Every data query embeds a tenant predicate inside the logical projection before
aggregation. All caller-supplied filter values use ClickHouse typed query parameters.

Logical events are projected by grouping `(tenant_id, dedup_key)` and selecting one complete field
tuple with `argMax(tuple(...), version)`, avoiding cross-row field mixing on version ties. List
endpoints use keyset pagination over `(event_time, dedup_key)`: application/user activity are
newest-first, while session timelines are oldest-first. The API currently implements application
activity, user activity, session timeline, and event detail.

## Consequences

- Ingestion and processing consumer runtime boundaries remain unchanged.
- Query load and scaling can be managed independently from Kafka consumption.
- Read-after-write is eventually consistent with the asynchronous processing pipeline.
- The existing ClickHouse sort key supports tenant/time filtering; application ID lacks a dedicated
  skipping index and may need a future measured optimization.
- Full-text search, multi-event investigation workflows, and historical aggregates remain separate
  future capabilities.
- A production Kubernetes deployment must add a query-api workload/service and gateway routes with
  the same verified-identity boundary; the current repository's Kubernetes gateway templates do not
  constitute a complete application deployment.

## Alternatives considered

1. Add query routes to ingestion: rejected because write and read workloads would share scaling,
   failure, and dependency boundaries.
2. Add HTTP serving to the processing consumer: rejected because consumer group lifecycle and
   read-serving lifecycle have different availability and scaling requirements.
3. Query Iceberg directly: rejected for this increment because ClickHouse is the existing serving
   projection and Iceberg query infrastructure is not included as an operational query service.
4. Use `FINAL` for all reads: rejected in favor of an explicit logical projection over `dedup_key`
   and `version`, avoiding reliance on merge timing and avoiding blanket `FINAL` cost.
