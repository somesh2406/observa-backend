# Observa Documentation

This index describes the current repository implementation. Decision records preserve historical
context; the architecture and service documents describe current runtime behavior.

## Getting started

- [Local setup](getting-started/local-setup.md) — prerequisites, Compose startup, ports, and
  verification.
- [Configuration](getting-started/configuration.md) — ingestion, processing-consumer, and query API settings,
  environment overrides, and validation.
- [Troubleshooting](getting-started/troubleshooting.md) — failure symptoms and actionable checks.

## Architecture

- [High-level design](architecture/hld.md) — components, runtime boundaries, and end-to-end flow.
- [Ingestion low-level design](architecture/lld-ingestion.md) — HTTP handler, validation, quota,
  raw evidence, and Kafka publication.
- [Gateway low-level design](architecture/lld-gateway.md) — Envoy JWT, TLS, and edge rate-limit
  configuration.
- [Event contract](architecture/event-contract.md) — accepted CloudEvents profile and validator
  behavior.
- [Kafka](architecture/kafka.md) — topics, keys, producer settings, consumer groups, and
  provisioning.
- [Processing consumer low-level design](architecture/processing-consumer-lld.md) — group
  lifecycle, validation, dual-sink processing, retries, DLQ, and offset safety.
- [Raw evidence object storage](architecture/raw-evidence-storage.md) — byte-preserving RustFS
  storage, immutable object versions, and failure semantics.
- [Iceberg storage low-level design](architecture/iceberg-storage.md) — Polaris catalog,
  PostgreSQL metadata, RustFS warehouse, table schema, deduplication, and recovery protocol.
- [Read path HLD](architecture/read-path-hld.md) — product read capabilities, service boundary, tenant isolation, and read-model decisions.
- [ClickHouse read path LLD](architecture/read-path-clickhouse-lld.md) — query repository, logical projection, cursor pagination, and API behavior.

## Operations

- [Local runbook](operations/runbook-local.md) — start, verify, inspect, and stop the local stack.
- [Topic provisioning runbook](operations/runbook-topic-provisioning.md) — catalogue-driven topic
  reconciliation.
- [Processing consumer reconciliation and DLQ redrive](operations/processing-consumer-reconciliation-and-dlq-redrive.md)
  — current recovery design and operator-controlled procedures; no automated reconciliation worker
  or redrive command is shipped.
- [Redis runbook](operations/runbook-redis.md) — separate edge and tenant Redis responsibilities.

## ADRs

- [ADR index](adr/README.md) — accepted/rejected decisions and implementation follow-ups.

## Reference

- [HTTP APIs](reference/api.md) — ingestion and tenant-scoped query endpoints, headers, pagination, and error codes.
- [Glossary](reference/glossary.md) — platform vocabulary.
- [Product contract](product-contract.md) — current product boundary and deferred views.
- [Engineering baseline](engineering-baseline.md) — repository modules and validation commands.

## Existing engineering records

- [Earlier HLD record](architecture/hld-v0.1.md)
- [Earlier ingestion LLD record](architecture/ingestion-lld-v0.1.md)
- [Ingestion local-development runbook](runbooks/ingestion-local-development.md)
- [Local Compose infrastructure record](runbooks/local-infrastructure-docker-compose.md)
- [CloudEvents v1 contract record](contracts/event-contract-v1.md)
- [Schema hosting record](contracts/schema-hosting.md)
- [Event contract acceptance tests](testing/event-contract-v1-acceptance.md)
- [Increment 0 acceptance record](testing/increment-0-acceptance.md)
- [Ingestion implementation acceptance record](testing/ingestion-implementation-acceptance.md)
- [Iceberg storage acceptance](testing/iceberg-storage-acceptance.md)
- [Processing consumer Phase 1 acceptance (historical)](testing/processing-consumer-phase1-acceptance.md)
- [Read path acceptance](testing/read-path-acceptance.md)
- [Postman ingestion test plan](testing/postman-ingestion-test-plan.md)
- [Gateway configuration notes](../deploy/gateway/README.md)
- [Local Compose notes](../deploy/local/README.md)
- [Ingestion service notes](../services/ingestion/README.md)
- [Processing consumer service notes](../services/processing-consumer/README.md)
- [Query API service notes](../services/query-api/README.md)

## Deferred capabilities

- Automated Iceberg-to-ClickHouse reconciliation/rebuild and repair execution.
- Operator-facing DLQ replay/redrive tooling and authorization workflow.
- Distributed Iceberg writer fencing and horizontal processing-consumer scaling.
- Full-text Event Search, multi-event investigation workflows, and Historical Analytics APIs/rollups.
- Prometheus metrics, OpenTelemetry tracing, and production lag/throughput dashboards.
