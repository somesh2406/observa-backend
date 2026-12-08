# Local Observa Compose Stack

Run from the repository root. Copy `.env.example` to `.env`, configure a valid test JWT issuer,
audience, JWKS endpoint and TLS files, then start the stack:

```sh
cp .env.example .env
make local-up
make local-logs
make test-integration
make local-down
```

## Services

| Service                   | Image / build                                              | Ports                               | Dependencies                                                                                            | Health check                                                   |
| ------------------------- | ---------------------------------------------------------- | ----------------------------------- | ------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| `redis-edge`              | `redis:7.4-alpine`                                         | `127.0.0.1:6379:6379`               | none                                                                                                    | `redis-cli ping`                                               |
| `redis-tenant`            | `redis:7.4-alpine`                                         | `127.0.0.1:6380:6379`               | none                                                                                                    | `redis-cli ping`                                               |
| `ratelimit-config`        | build `deploy/local/rate-limit/Dockerfile`                 | none                                | none                                                                                                    | none; one-shot successful exit                                 |
| `ratelimit`               | `envoyproxy/ratelimit:v1.4.0`                              | internal `8081` gRPC, `8080` HTTP   | healthy `redis-edge`; successful `ratelimit-config`                                                     | none                                                           |
| `kafka`                   | `apache/kafka:4.3.1`                                       | `127.0.0.1:9092:9092`               | none                                                                                                    | broker API versions command                                    |
| `vault`                   | `hashicorp/vault:2.1.2`                                    | `127.0.0.1:8200:8200`               | none                                                                                                    | `vault status`                                                 |
| `ingestion`               | root `Dockerfile`, target `ingestion`                      | internal `8080`; not host-published | healthy Kafka, healthy `redis-tenant`, successful topic provisioner and RustFS bucket init              | `GET /health/ready` (Kafka, Redis, RustFS)                     |
| `rustfs`                  | `rustfs/rustfs:1.0.5`                                      | `127.0.0.1:9000`, `127.0.0.1:9001`  | none                                                                                                    | `/health`                                                      |
| `rustfs-bucket-init`      | `amazon/aws-cli:2.36.14`                                   | none                                | healthy RustFS                                                                                          | one-shot bucket creation                                       |
| `polaris-db`              | `postgres:18.6-alpine`                                     | internal `5432`                     | none                                                                                                    | `pg_isready`                                                   |
| `polaris-schema-init`     | `postgres:18.6-alpine`                                     | none                                | healthy PostgreSQL                                                                                      | idempotent schema/ownership preparation                        |
| `polaris-bootstrap`       | `apache/polaris-admin-tool:1.8.0`                          | none                                | healthy PostgreSQL                                                                                      | one-shot versioned schema and realm bootstrap                  |
| `polaris`                 | `apache/polaris:1.8.0`                                     | `127.0.0.1:8181`, `127.0.0.1:8182`  | healthy PostgreSQL, successful Admin Tool bootstrap and bucket init                                     | `/q/health`                                                    |
| `polaris-catalog-init`    | local `deploy/local/polaris/catalog-init.Dockerfile` image | none                                | healthy Polaris                                                                                         | one-shot catalog and grants bootstrap                          |
| `clickhouse`              | `clickhouse/clickhouse-server:25.8.2.29-alpine`            | `127.0.0.1:8123` HTTP               | none                                                                                                    | authenticated `SELECT 1`; persistent normalized-event database |
| `clickhouse-init`         | same ClickHouse image                                      | none                                | healthy ClickHouse                                                                                      | one-shot idempotent normalized-event schema migration          |
| `processing-consumer`     | root `Dockerfile`, target `processing-consumer`            | internal `8081`; not host-published | healthy Kafka, successful topic provisioner, Polaris catalog, RustFS bucket init and healthy ClickHouse | `GET /health/ready` (Kafka, Iceberg catalog and ClickHouse)    |
| `query-api`               | root `Dockerfile`, target `query-api`                      | internal `8082`; not host-published | healthy ClickHouse and successful ClickHouse schema init                                                | `GET /health/ready` (ClickHouse)                               |
| `envoy`                   | `deploy/gateway/Dockerfile`                                | `127.0.0.1:8443:8443`               | healthy ingestion; started rate-limit service                                                           | Envoy admin `/ready`                                           |
| `kafka-topic-provisioner` | root `Dockerfile`, target `topic-provisioner`              | none                                | healthy Kafka                                                                                           | none; one-shot successful exit                                 |

Source: `deploy/local/docker-compose.yml:6-279`. Ports and health checks are container-level
where shown; the rate-limit service and one-shot jobs have no Compose health check.

## Important behavior

The `ingestion` service persists exact request bytes to the versioned, COMPLIANCE-locked `observa-raw-evidence` bucket before Kafka publication. The Kafka record carries the bucket, key, version ID, SHA-256, and size as trusted headers. The bucket initializer configures lifecycle expiry after the same retention interval. The `processing-consumer` starts after Kafka/topic provisioning and the Iceberg catalog/object-store bootstrap. The `polaris-schema-init` job prepares the PostgreSQL schema even when an existing data volume is reused; `polaris-bootstrap` then runs the version-matched Polaris 1.8.0 Admin Tool against that same schema as the server; this is mandatory because Polaris 1.8.0 does not create relational tables automatically at server startup. It uses the `observa-processing-v1` group, subscribes to `observa.events.v1`, and writes immutable raw evidence to Iceberg and a normalized analytical projection to ClickHouse before committing source offsets. Both sinks must succeed before the dual-sink processor returns success. A partial success is replayed safely: Iceberg uses its snapshot checkpoints and ClickHouse uses a stable Kafka-batch insert token plus a logical dedup key. After retries are exhausted, the existing DLQ handoff remains the alternate durable path and the source offset advances only after DLQ acknowledgement. The existing topic catalogue provisions `observa.events.dlq.v1`; permanent or exhausted processing failures continue to use the existing DLQ path. The Iceberg snapshot checkpoint merge currently requires one consumer replica. Its health listener is private to the Compose network. The integrated Compose environment labels the stack `development` to permit the private-network HTTP RustFS endpoint, but explicitly sets `development.allow_unauthenticated=false`; JWT-authenticated mode remains mandatory. The integrated Compose environment overrides the sample config to use authenticated mode,
binds ingestion to `0.0.0.0:8080` inside the private Compose network, and connects it to
`redis-tenant:6379`. It uses the Compose-specific
`OBSERVA_COMPOSE_TENANT_RATE_LIMIT_REDIS_ADDRESS` override so the host-side
`OBSERVA_TENANT_RATE_LIMIT_REDIS_ADDRESS=127.0.0.1:6380` in `.env.example` cannot accidentally
make the container connect to itself. The host only reaches ingestion through Envoy on loopback
port `8443`.

The checked-in RustFS, Polaris, PostgreSQL, and root-principal fallback credentials are local-only. Set unique values in `.env` before running this stack; do not expose the local endpoints outside loopback. The bucket initializer enables versioning and COMPLIANCE Object Lock with `OBSERVA_RUSTFS_RETENTION_DAYS` (one day by default for local development only). Production retention must be set from the approved legal/compliance policy.

The `make test-integration` smoke test checks both health endpoints and verifies that an event
request without a JWT receives `401`. It does not verify successful publishing with a valid JWT.

## Logs and teardown

```sh
make local-logs
make local-down
```

`make local-down` preserves named volumes. Use
`docker compose -f deploy/local/docker-compose.yml down --volumes --remove-orphans` only when
intentionally deleting local Kafka and tenant Redis data.

## ClickHouse dual-sink verification

The `clickhouse` service persists `observa_clickhouse_data` and initializes
`observa.normalized_events` from `clickhouse/init/001-normalized-events.sql`. The one-shot `clickhouse-init` job applies the SQL migration each time Compose runs the job; the
processing consumer verifies the pre-provisioned table at startup and does not need DDL privileges. The ClickHouse HTTP endpoint is
published only on loopback at `127.0.0.1:8123`; Compose uses the service DNS name `clickhouse:8123`.

The consumer is configured with `OBSERVA_PROCESSING_CLICKHOUSE_ENABLED=true`. Set a unique
`OBSERVA_CLICKHOUSE_PASSWORD` in `.env`; the Compose default is development-only. To reapply the
idempotent migration manually after changing schema files, run
`docker compose -f deploy/local/docker-compose.yml run --rm clickhouse-init`. The ClickHouse
writer participates in the consumer readiness check.

The ingestion `202 Accepted` only confirms Kafka publication. Wait for downstream processing (poll with a bounded timeout), then query ClickHouse:

```sql
SELECT tenant_id, event_id, event_name, event_time, received_at,
       kafka_topic, kafka_partition, kafka_offset, raw_evidence_sha256
FROM observa.normalized_events
WHERE tenant_id = 'TENANT_ID' AND event_id = 'EVENT_ID'
ORDER BY version DESC
LIMIT 1;
```

Verify the same tenant/event identity in `observa.events.raw_events` using the configured Iceberg
query engine. Both results should contain the same CloudEvents ID and Kafka origin coordinates.

## ClickHouse read API

The `query-api` service is a separate read-only Go process. It is reachable externally only through
Envoy and is not published on a host port. Envoy requires JWT authentication for all `/v1/*` routes
and forwards the verified `tenant_id` claim as `X-Observa-Tenant`. The query API uses the same
ClickHouse credentials as the local processing consumer but performs only SELECT queries.

Implemented endpoints:

- `GET /v1/applications/{applicationID}/activity`
- `GET /v1/sessions/{sessionID}/timeline`
- `GET /v1/users/{userID}/activity`
- `GET /v1/events/{eventID}` (optional `source` query parameter for CloudEvents ID disambiguation)

List endpoints accept `limit`, `from`, `to`, and `cursor`. Tenant scope is mandatory and embedded
in every ClickHouse query. The query repository groups by tenant/dedup key and uses `argMax` over
`version` to provide a logical view without requiring background ReplacingMergeTree merges.
Read-after-write is asynchronous: ingestion `202` confirms Kafka publication, not query visibility.
See `docs/architecture/read-path-hld.md`, `docs/architecture/read-path-clickhouse-lld.md`, and
`services/query-api/README.md`.
