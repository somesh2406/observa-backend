# Observa Read Path — High-Level Design

## 1. Purpose and scope

The read path exposes tenant-scoped activity and event detail over the normalized ClickHouse
projection produced by the existing processing consumer. It is deliberately separate from the
ingestion and processing write path. The current increment implements Application Activity, User
Activity, Session Timeline, and Event Detail. Event Search, broader Event Investigation workflows,
and Historical Analytics are defined as product capabilities but remain later increments.

## 2. Product capabilities

| Capability | Meaning | Current implementation |
|---|---|---|
| Application Activity | Chronological events associated with one business application within a tenant | `GET /v1/applications/{applicationID}/activity` |
| User Activity | Chronological events associated with one user within a tenant | `GET /v1/users/{userID}/activity` |
| Session Timeline | Chronological reconstruction of events sharing a session identifier | `GET /v1/sessions/{sessionID}/timeline` |
| Event Search | Search events by supported filters and, in a later increment, indexed text/attributes | Not implemented; future API capability |
| Event Investigation | Inspect one event and use its request, trace, span, session, source, and evidence references to pivot to related records | Event detail is implemented; multi-event investigation workflow is future work |
| Historical Analytics | Aggregated trends, counts, outcomes, and time-series over retained normalized events | Not implemented; future analytical query capability |

## 3. Architecture

```mermaid
flowchart LR
  C[Client] --> E[Envoy TLS + JWT]
  E -->|verified tenant claim| Q[Query API]
  Q --> R[ClickHouse Query Repository]
  R --> CH[(observa.normalized_events)]
  K[Kafka] --> P[Processing Consumer]
  P --> CH
  P --> I[(Iceberg raw evidence)]
```

The query API is an independent Go service. It does not share the processing consumer's Kafka group,
write credentials, or runtime lifecycle. It reads ClickHouse only. Iceberg remains the durable raw
evidence/analytical lake; ClickHouse is the serving projection for low-latency operational activity
queries. Event detail returns the original CloudEvents JSON stored in `event_json`, Kafka origin coordinates,
contract version, raw-evidence references, and the trusted normalized metadata available in ClickHouse.

## 4. Identity and tenant isolation

Envoy validates the JWT issuer, audience, signature, and expiry using the configured JWKS endpoint.
The verified `tenant_id` claim is mapped to `X-Observa-Tenant`. The query service requires this
header and does not accept tenant scope from query parameters, path variables, or request bodies.
Every ClickHouse data query includes `tenant_id = {tenant_id:String}` inside the logical projection
subquery. This is the mandatory isolation predicate, not an optional filter.

The query API is not host-published in local Compose and is reachable through Envoy on the private
Compose network. A deployment that exposes the service directly must add equivalent verified
identity middleware; a caller-controlled tenant header is not an authentication mechanism.

## 5. Read model and deduplication

The existing table is `ReplacingMergeTree(version)` ordered by
`(tenant_id, event_time, session_id, dedup_key)`. Background merges are asynchronous, so reads must
not assume one physical row per logical event. The query repository creates a logical projection by
filtering to the authenticated tenant and grouping by `(tenant_id, dedup_key)`, selecting the
complete projected tuple with `argMax(tuple(...), version)`. This keeps all returned fields from the
same physical row even when version values tie. This avoids depending on `FINAL` and makes the read
semantics explicit. The stable logical key is the existing SHA-256 dedup key derived by the writer
from tenant, source identity, CloudEvents source, and CloudEvents ID.

## 6. APIs and pagination

All list APIs support `limit` (default 50), optional RFC3339 `from` and `to`, and an opaque cursor.
The maximum page size is configurable and defaults to 200 (hard maximum 1000). Pagination is keyset
based on `(event_time, dedup_key)` rather than offset pagination. Application and user activity are
ordered descending (newest first); session timelines are ordered ascending to preserve event sequence.
The next cursor is constructed from the last returned logical row. Every subsequent query repeats
the tenant filter.
The cursor is only a pagination position, never an authorization credential.

CloudEvents IDs are unique only within a source in the general CloudEvents model. Therefore the
Event Detail endpoint accepts an optional `source` query parameter. If an ID maps to multiple
sources in one tenant and no source is supplied, the API returns `409 ambiguous_event_id` rather
than selecting an arbitrary event.

## 7. Performance and limits

The existing ClickHouse sort key begins with `tenant_id` and includes `event_time`, supporting
tenant-scoped time-window reads. Existing bloom indexes cover `user_id` and `session_id`. The
current schema has no dedicated skipping index for `business_application_id` or `event_id`;
application activity and event detail may scan more data within a tenant. The API applies a bounded ClickHouse execution time, result-row
limit, HTTP timeout, and page-size limit. If workload measurements show application/user/event-detail latency is insufficient, add a separately
reviewed projection/materialized view or indexes through
an explicit schema migration; do not silently mutate the current table at query-service startup.

## 8. Failure behavior

- Missing verified tenant header: `401`.
- Invalid pagination/time filters: `400`.
- No matching event detail: `404`.
- Ambiguous CloudEvents ID: `409`.
- ClickHouse query failure: generic `502` response; internal details are logged by infrastructure,
  not returned to clients.
- Readiness checks ClickHouse connectivity; liveness does not depend on ClickHouse.

## 9. Explicitly deferred

- Full-text search across event names, subjects, and arbitrary attributes.
- Investigation graph/correlation expansion across request, trace, and span identifiers.
- Aggregated historical analytics and pre-aggregated rollups.
- Iceberg-backed historical backfill and ClickHouse projection rebuild/reconciliation.
- Fine-grained user/application authorization beyond tenant isolation.
- Query caching, asynchronous exports, and user-defined query DSL.
