# Observa Backend: MVP Readiness Review

Status of the backend against a Minimum Viable Product, and the work required
to complete it. Based on a review of this repository and its sibling
repositories (`observa-sdk-base`, `observa-auth-server`,
`observa-event-contracts`) as of 2026-12-13. No code was changed.

- [1. MVP definition](#1-mvp-definition)
- [2. Summary](#2-summary)
- [3. Capability inventory](#3-capability-inventory)
- [4. Idempotency and backpressure](#4-idempotency-and-backpressure)
- [5. Required to complete the MVP (P0)](#5-required-to-complete-the-mvp-p0)
- [6. Required before production launch (P1)](#6-required-before-production-launch-p1)
- [7. After the MVP (P2)](#7-after-the-mvp-p2)
- [8. Decisions needed](#8-decisions-needed)
- [9. Suggested order of work](#9-suggested-order-of-work)
- [10. How this review was done](#10-how-this-review-was-done)

## 1. MVP definition

This definition comes from the product intent in the project's history (the
product contract and ADR-012 in git, and the SDK and auth-server repositories).

> A tenant's web and mobile applications send events through the Observa SDKs.
> The backend accepts them securely, stores them durably and verifiably, and lets
> authorized users of that tenant retrieve them through four views:
> **application activity, user activity, session timeline and event detail.**

The MVP is complete when all of the following hold:

1. Real SDK clients can send events that are attributed to the correct tenant
   and source without trusting the client.
2. Accepted events are stored durably, with no silent loss.
3. A tenant can read only its own events through the four views.
4. The system can be deployed, operated and recovered by someone other than its
   authors.

## 2. Summary

**The write path is strong; the product is not yet usable end to end.**

Ingestion, raw evidence, the event contract, Kafka, the dual-sink processing
consumer, deduplication and failure handling are implemented and well tested.
The gaps are elsewhere:

- **Reading.** No query API exists.
- **Authenticating real clients.** The SDKs send no credentials and the
  planned auth server does not support them.
- **Operating it.** There are no metrics, alerts, production deployment, CI,
  maintenance jobs or DLQ redrive.

| Area | Status |
|---|---|
| Ingestion API, event contract, raw evidence | Present |
| Event log, processing, Iceberg history, ClickHouse projection | Present (not yet run end to end) |
| Idempotency and backpressure | Mostly present; see [section 4](#4-idempotency-and-backpressure) |
| Read path (query API and read-optimized data model) | **Missing** |
| Authentication of SDK traffic, tenant and source registry | **Missing** |
| Observability, alerting, DLQ redrive | **Missing** |
| Data lifecycle (retention, maintenance, deletion) | **Partial** |
| Production deployment, CI, end-to-end verification | **Missing** |

## 3. Capability inventory

Legend: ✅ present · 🟡 partial · ❌ missing.

### Write path

| Capability | Status | Evidence / gap |
|---|---|---|
| HTTPS edge, routing, CORS | ✅ | `deploy/gateway/envoy.yaml` |
| Edge rate limit (fail closed) | ✅ | Envoy rate-limit filter + Redis |
| Per-tenant quota | ✅ | `services/ingestion/internal/ratelimit` |
| Event contract (Go library + JSON Schemas + fixtures) | ✅ | `libs/eventcontract`, `schemas/`, published by `observa-event-contracts` |
| Raw evidence, byte for byte, Object Lock, hash in Kafka headers | ✅ | `services/ingestion/internal/evidence` |
| `202` only after evidence and Kafka acknowledgement | ✅ | `services/ingestion/internal/ingestion/handler.go` |
| Declarative Kafka topics with drift detection | ✅ | topic provisioner, `deploy/local/kafka/topics.yaml` |
| Same validation at ingestion and in the consumer | 🟡 | The consumer also rejects invalid UTF-8, timestamps outside 1900–2262 and whitespace in `session_id`. Ingestion accepts these with `202` and they later go to the DLQ, so the producer is never told |
| `Retry-After` on `429`/`503` | ❌ | The SDK honours it (`observa-sdk-base/sdks/web/src/transport.ts`); ingestion never sends it |

### Processing and storage

| Capability | Status | Evidence / gap |
|---|---|---|
| Commit only after durable processing; DLQ with broker acknowledgement | ✅ | `services/processing-consumer` (unit, race and mutation tested) |
| Permanent / transient / fatal error classification | ✅ | Transient outages never reach the DLQ |
| Bounded processing, commit and rebalance times | ✅ | `consumer.attempt_timeout`, poll budget |
| Historical store: Iceberg on Polaris + RustFS | ✅ | `icebergstore`, `deploy/local` |
| Hot store: ClickHouse projection | ✅ | `clickhousestore`, `001-normalized-events.sql` |
| ClickHouse model fit for the four views | ❌ | Sort key is `(tenant_id, dedup_key)` with no time component, and no index on `business_application_id`. Every view would scan a tenant's full history |
| Iceberg maintenance (compaction, snapshot expiry, orphan cleanup) | ❌ | Not implemented. The per-batch dedup scan grows with the table |
| Rebuild ClickHouse from Iceberg | ❌ | Losing or corrupting ClickHouse is recoverable only within Kafka retention (3 days locally, 7 in production) |
| DLQ inspection and redrive | ❌ | Records are preserved with metadata; nothing replays them |
| Horizontal scaling of the consumer | 🟡 | Kafka partitions allow it; concurrent Iceberg commits to one table are not fenced or load-tested |

### Read path

| Capability | Status | Evidence / gap |
|---|---|---|
| Query API (application activity, user activity, session timeline, event detail) | ❌ | Designed in ADR-012 (`git show HEAD:docs/decisions/ADR-012-clickhouse-query-api.md`) but never committed; only gateway templates and `scripts/test-integration.sh` refer to it |
| Read authorization (who may read which tenant) | ❌ | No reader identity model |

### Identity, security and tenancy

| Capability | Status | Evidence / gap |
|---|---|---|
| Identity taken from trusted headers, never from the payload | ✅ | ingestion handler, consumer key/header checks |
| Gateway JWT validation | 🟡 | Kubernetes template only; disabled in local Envoy |
| Token issuer | ❌ | `observa-auth-server` contains a task plan only, no code. `.env.example` points at an external SSO |
| Authentication model for browser/mobile SDKs | ❌ | The SDKs state "No credential options exist". The planned auth server supports only confidential backend clients (client credentials) and explicitly excludes browser/mobile clients |
| Tenant and source registry (create, disable, rotate) | ❌ | Tenants and sources are free strings in JWT claims |
| Spoofing protection for `X-Observa-Tenant` / `X-Observa-Source` | 🟡 | Envoy documents that a claim header "is only reserved for jwt claim; any other value will be overwritten". Behaviour when the claim is missing is undocumented, and the local Envoy does not strip these headers |
| Secret management | 🟡 | Vault for Kafka SASL only; other secrets come from environment variables |
| Data deletion / privacy | ❌ | Undecided. Object Lock COMPLIANCE and the append-only Iceberg table make per-user erasure impossible today |

### Operations

| Capability | Status | Evidence / gap |
|---|---|---|
| Structured JSON logs | ✅ | All services |
| Health endpoints | ✅ | All services. The consumer's liveness check never detects a stuck consumer |
| Metrics (Prometheus) and tracing | ❌ | None. No measure of consumer lag, DLQ rate, ingest latency, sink errors or quota rejections |
| Alerting and runbooks | ❌ | None |
| Production deployment (Kubernetes manifests/Helm for services and infrastructure) | ❌ | Only gateway templates exist |
| CI (build, vet, test, race, image build, schema check) | ❌ | No pipeline in the repository |
| End-to-end verification | ❌ | The local stack has never been run end to end. `scripts/test-integration.sh` tests a query API that does not exist and requires JWT |
| Load and capacity baseline | ❌ | No throughput target or load test |
| Backup and restore (Polaris PostgreSQL, ClickHouse, object storage) | ❌ | None |

## 4. Idempotency and backpressure

### Idempotency: mostly present

| Point | Behaviour |
|---|---|
| Client retry after `503` | Safe: retry with the same event `id` (documented ingestion contract) |
| Ingestion | **No deduplication.** A resubmitted event creates a new evidence object and a new Kafka record |
| Kafka producer | Idempotent producer, `acks=all`. An unknown outcome can still produce a duplicate |
| Iceberg | Logical deduplication by `dedup_key` = hash(tenant, source, event source, event id). Duplicates do not reach the history |
| ClickHouse | Insert tokens make identical retries idempotent; `ReplacingMergeTree` collapses duplicates eventually. Reads must deduplicate (`FINAL` or `argMax`, as ADR-012 planned) |
| Across sinks | At-least-once; replay is safe. No exactly-once guarantee, by design |

**Gaps:**

- Iceberg and ClickHouse keep different copies when one event `id` is re-sent
  with a different body: Iceberg keeps the first, ClickHouse the latest.
- A whitespace mismatch in `session_id` sends valid events to the DLQ.

Neither blocks the MVP if documented; the second should be fixed (P0-6).

### Backpressure: mostly present

| Layer | Mechanism | Gap |
|---|---|---|
| Client (SDK) | Offline queue, capped exponential backoff, honours `Retry-After` | Backend never sends `Retry-After` |
| Edge | Global rate limit, fail closed | |
| Ingestion | Per-tenant quota (fail closed), body limit, server timeouts, bounded publish timeout returning `503` | No cap on concurrent in-flight requests per instance |
| Kafka | Durable buffer between ingest and processing (3–7 days retention) | Nothing measures or alerts on consumer lag. Data is lost if lag exceeds retention |
| Processing consumer | Pull-based, bounded fetch bytes, per-unit deadlines, poll budget | Throughput unmeasured; scaling out is untested |
| Sinks | Retries with backoff; the consumer stops instead of overloading a failing sink | |

**Conclusion:** the mechanisms exist. What's missing is the signal: lag and
DLQ metrics, alerts and `Retry-After`. Without them, Kafka retention can expire
unnoticed during a long outage.

## 5. Required to complete the MVP (P0)

### P0-1 Query API service

A read-only `services/query-api`, following ADR-012:

- **Endpoints:** application activity, user activity, session timeline, event
  detail.
- **Isolation:** a tenant predicate on every query. Typed ClickHouse
  parameters only.
- **Deduplication:** logical dedup over `(tenant_id, dedup_key)` by `version`.
- **Pagination:** keyset over `(event_time, dedup_key)`.
- **Contract:** an OpenAPI specification, health endpoints, and the same
  config, logging and lifecycle conventions as the other services.
- **Routing:** through Envoy behind JWT, using the existing
  `http-route.yaml.tmpl` paths.

*Acceptance:*

- Each view returns only the calling tenant's events.
- Pagination is stable while new data arrives.
- Duplicate physical rows never appear.

### P0-2 Read-optimized ClickHouse model

Today's table is ordered for deduplication, not for reading. Add
query-oriented structures for the four access patterns:

- tenant + user + time;
- tenant + session + time;
- tenant + application + time;
- tenant + event id.

Options include ClickHouse projections or materialized views. Add a time-based
partition so retention can drop whole partitions. Design this **before** P0-1,
and size it against a target data volume (see section 8).

### P0-3 Authentication for SDK traffic

Decide and implement how browser and mobile clients prove their tenant and
source. Common patterns:

- a publishable per-source ingest key, mapped server-side to tenant/source,
  with an allowed-origin list and quotas;
- short-lived tokens minted by the customer's own backend.

The gateway (or a small auth component) must turn this into trusted
`X-Observa-Tenant` / `X-Observa-Source` headers. The current auth-server plan
(client credentials only) covers server-to-server producers, not the SDKs.

### P0-4 Token issuer and gateway enforcement

- Deliver the auth server (or adopt the external SSO) for backend producers and
  for query-API users.
- Enable JWT validation at the gateway.
- Explicitly strip any client-supplied `X-Observa-*` headers before claim
  mapping.
- Verify with tests: a request carrying a spoofed header and a token without
  the claim must be rejected.

### P0-5 Tenant and source registry

A minimal administrative capability:

- create and disable tenants and sources;
- issue and rotate their credentials;
- revoke credentials immediately.

This is the source of truth for P0-3 and P0-4. The auth-server plan (tasks
02–04) already scopes most of it.

### P0-6 Validation parity at ingestion

Ingestion must reject, with a `400`, every record the consumer would reject:

- invalid UTF-8;
- event times outside 1900-01-01 to 2262-04-11;
- whitespace around `session_id`, or make both services use one key rule.

Otherwise producers get `202` for events that end up in the DLQ.

### P0-7 End-to-end verification

1. Run the local stack.
2. Send an event through Envoy and confirm it in Iceberg, ClickHouse and the
   query API.
3. Exercise the failure paths: invalid event to the DLQ, sink outage with no
   loss, restart replay.
4. Replace `scripts/test-integration.sh` with a suite that matches the real
   system.
5. Confirm RustFS supports Polaris credential vending and writes to the Object
   Lock warehouse bucket.

### P0-8 Minimum observability

Prometheus metrics with alerts:

- **Ingestion:** request rate, latency, status codes, quota rejections.
- **Processing consumer:** consumer lag, DLQ publications, sink errors by
  class, batch latency.
- **Retention guard:** an alert when lag approaches Kafka retention.

Also replace the consumer's always-OK liveness check with a progress-based one.

## 6. Required before production launch (P1)

| # | Item | Why |
|---|---|---|
| P1-1 | Production deployment (Kubernetes manifests or Helm) for all services and their configuration; managed or operated Kafka, PostgreSQL, ClickHouse, object storage | Only gateway templates exist |
| P1-2 | CI pipeline: build, vet, unit, race (Linux), contract schema check, image build, vulnerability scan | Nothing enforces quality today |
| P1-3 | DLQ inspection and redrive tool, with an authorization workflow | DLQ records otherwise accumulate with no recovery |
| P1-4 | Iceberg maintenance jobs (compaction, snapshot expiry, orphan-file removal) | Write latency grows without them |
| P1-5 | Retention policy per store: ClickHouse TTL, Iceberg expiry, evidence Object Lock period | Storage grows without bound; compliance requirements unknown |
| P1-6 | Backup and restore for the Polaris database and ClickHouse; documented recovery procedure | The catalog database is a single point of loss |
| P1-7 | ClickHouse rebuild/reconciliation from Iceberg | Recovery beyond Kafka retention |
| P1-8 | Load test and capacity baseline (events/s per instance, consumer throughput, query latency) | Sizing and scaling decisions need numbers |
| P1-9 | `Retry-After` on `429`/`503`; per-instance in-flight request limit in ingestion | Completes backpressure toward clients |
| P1-10 | Consistent secret management (Vault or platform secrets) for all credentials, and TLS between internal services | Today only Kafka SASL uses Vault |
| P1-11 | Runbooks: consumer stopped, DLQ growth, lag, sink outage, credential rotation | Operability by on-call staff |

## 7. After the MVP (P2)

These were explicitly deferred in the product history:

- full-text and attribute search;
- historical aggregates and dashboards;
- investigation and correlation workflows;
- a batch ingestion endpoint (the SDKs send one event per request);
- an event-name registry;
- distributed Iceberg writer fencing for multi-instance writes;
- OpenTelemetry tracing across services;
- a user-facing UI.

## 8. Decisions needed

| Decision | Options | Affects |
|---|---|---|
| SDK authentication model | Publishable ingest keys / backend-minted tokens / other | P0-3, auth-server scope |
| Token issuer | Build `observa-auth-server` / use the existing external SSO / both (machines vs users) | P0-4, P0-5 |
| Who reads data and how they log in | Tenant staff via SSO / API clients / both | P0-1, P0-4 |
| Read-after-write expectation | Eventual (seconds) is acceptable / stronger required | P0-1 |
| Retention and deletion | Retention per store; whether per-user erasure is required (it conflicts with Object Lock COMPLIANCE and append-only history) | P1-5, data model |
| Target scale | Events per second, tenants, history kept | P0-2, P1-8 |
| Duplicate winner rule | Keep first (Iceberg) vs latest (ClickHouse); align both | Data correctness |

## 9. Suggested order of work

```mermaid
flowchart LR
    D[Decisions: auth model, scale, retention] --> M[P0-2 read model]
    D --> A[P0-3/4/5 auth and tenant registry]
    V[P0-6 validation parity] --> E2E[P0-7 end-to-end verification]
    M --> Q[P0-1 query API]
    A --> Q
    Q --> E2E
    O[P0-8 observability] --> E2E
    E2E --> P1[P1 production readiness]
```

1. Make the decisions in section 8.
2. In parallel:
   - P0-6 validation parity (small);
   - P0-8 observability;
   - P0-2 read model design.
3. Build the authentication path (P0-3, P0-4, P0-5) and the query API (P0-1).
4. Run the end-to-end verification (P0-7). The MVP is complete when it passes.
5. Work through the P1 items for production launch.

## 10. How this review was done

- **Source code** of every service, library, deployment file and script in this
  repository. What is present was confirmed in code, not taken from
  documentation.
- **Product intent** from the git history (product contract, ADR-012) and the
  sibling repositories:
  - SDK transport and configuration in `observa-sdk-base`;
  - the task plan in `observa-auth-server`;
  - published schemas in `observa-event-contracts`.
- **External behaviour** checked against vendor sources: Apache Polaris 1.8.0
  source and guides, iceberg-go, franz-go and Envoy `jwt_authn` documentation.
- **Industry practice** for event-collection platforms: authenticated
  collectors, a durable log, dead-letter handling with replay, a raw immutable
  archive, a query-optimized serving store, and operational metrics. This was
  used to judge completeness.

Each gap names the file or fact it is based on, so it can be re-checked as the
code changes.
