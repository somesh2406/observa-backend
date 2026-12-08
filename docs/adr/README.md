# Architecture Decision Records

The accepted/rejected decisions remain at their original paths under `docs/decisions/`.
Implementation notes are added to the records where the file is Markdown. All ADR records are Markdown files and retain their existing filenames.

| ADR | Decision | Status | Record |
|---|---|---|---|
| ADR-001 | Repository and service boundaries | Superseded in part; runtime boundary principles remain accepted | [ADR-001](../decisions/ADR-001-repository-and-service-boundaries.md) |
| ADR-002 | Ingestion acceptance boundary | Accepted | [ADR-002](../decisions/ADR-002-ingestion-acceptance-boundary.md) |
| ADR-003 | Go Kafka client | Selected; implementation added, target-environment verification pending | [ADR-003](../decisions/ADR-003-kafka-go-client.md) |
| ADR-004 | Vault-backed runtime secrets | Accepted | [ADR-004](../decisions/ADR-004-vault-secret-management.md) |
| ADR-005 | Go workspace and module boundaries | Accepted | [ADR-005](../decisions/ADR-005-go-workspace-and-module-boundaries.md) |
| ADR-006 | Local Docker Compose infrastructure | Historical; integrated Envoy-fronted stack is the default end-to-end path | [ADR-006](../decisions/ADR-006-local-compose-infrastructure.md) |
| ADR-007 | Envoy edge gateway and tenant isolation | Accepted | [ADR-007](../decisions/ADR-007-edge-gateway-and-tenant-isolation.md) |
| ADR-008 | Kafka topic provisioning strategy | Accepted | [ADR-008](../decisions/ADR-008-kafka-topic-provisioning-strategy.md) |
| ADR-009 | Separate Redis instances for edge and tenant quota | Accepted | [ADR-009](../decisions/ADR-009-redis-isolation.md) |
| ADR-010 | Processing consumer runtime and acknowledgement boundary | Accepted; implementation follow-up recorded | [ADR-010](../decisions/ADR-010-processing-consumer-runtime.md) |
| ADR-011 | Processing durability boundary and idempotency | Accepted; dual-sink implementation documented | [ADR-011](../decisions/ADR-011-processing-durability-and-idempotency.md) |
| ADR-012 | Separate tenant-scoped ClickHouse Query API | Accepted | [ADR-012](../decisions/ADR-012-clickhouse-query-api.md) |

## Implementation note

The records are decision history. Current runtime behavior is documented in
[architecture HLD](../architecture/hld.md), [Kafka](../architecture/kafka.md), [processing consumer LLD](../architecture/processing-consumer-lld.md),
[Gateway LLD](../architecture/lld-gateway.md), and [Redis runbook](../operations/runbook-redis.md).

