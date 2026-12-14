# Local Environment

A Docker Compose stack that runs the complete pipeline on one machine:

**Envoy → Ingestion → Kafka → Processing consumer → Iceberg (Polaris + RustFS) and ClickHouse**

For local development only. All credentials are fixed local defaults.

- [Services](#services)
- [Start-up order](#start-up-order)
- [Running the stack](#running-the-stack)
- [Sending and verifying an event](#sending-and-verifying-an-event)
- [Configuration and credentials](#configuration-and-credentials)
- [Stopping and resetting](#stopping-and-resetting)
- [Verification status](#verification-status)

## Services

Defined in [`docker-compose.yml`](docker-compose.yml), project `observa-local`,
network `observa-local-net`. Host ports bind to `127.0.0.1` only.

| Service | Image / build | Role | Host port |
|---|---|---|---|
| `envoy` | `deploy/gateway/Dockerfile` | Public entry point (HTTPS) | 8443 |
| `ratelimit`, `ratelimit-config`, `redis-edge` | `envoyproxy/ratelimit`, Redis 7.4 | Edge rate limit | 6379 |
| `ingestion` | `Dockerfile` target `ingestion` | Event API | — |
| `redis-tenant` | Redis 7.4 (AOF) | Per-tenant quota | 6380 |
| `kafka` | `apache/kafka:4.3.1` (KRaft) | Event log. Internal `kafka:29092`, host `localhost:9092` | 9092 |
| `kafka-topic-provisioner` | `Dockerfile` target `topic-provisioner` | Creates topics from [`kafka/topics.yaml`](kafka/topics.yaml) (one-shot) | — |
| `rustfs` | `rustfs/rustfs:1.0.5` | S3-compatible storage (console on 9001) | 9000, 9001 |
| `rustfs-bucket-init` | `amazon/aws-cli` | Creates `observa-warehouse` and `observa-raw-evidence` with versioning and Object Lock (one-shot) | — |
| `polaris-postgres` | `postgres:18.6` | Polaris metastore | — |
| `polaris-db-schema-init` | `postgres:18.6` | Creates `polaris_schema` (one-shot) | — |
| `polaris-bootstrap` | `apache/polaris-admin-tool:1.8.0` | Creates the realm `POLARIS` and root principal (one-shot) | — |
| `polaris` | `apache/polaris:1.8.0` | Iceberg REST catalog | — |
| `polaris-setup` | [`polaris/Dockerfile`](polaris/Dockerfile) | Creates the catalog, roles and the consumer's principal (one-shot) | — |
| `clickhouse` | `clickhouse/clickhouse-server:26.8.63.7` | Analytical store | — |
| `clickhouse-schema-init` | same image | Applies [`clickhouse/001-normalized-events.sql`](clickhouse/001-normalized-events.sql) (one-shot) | — |
| `processing-consumer` | `Dockerfile` target `processing-consumer` | Kafka → Iceberg + ClickHouse | — |
| `vault` | `hashicorp/vault:2.1.2` (dev mode) | Secrets; unused by default because local Kafka has no SASL | 8200 |

Persistent volumes:

- `observa_kafka_data`
- `redis-tenant-data`
- `observa_rustfs_data`
- `observa_polaris_postgres_data`
- `observa_clickhouse_data`

Every one-shot job is idempotent and runs again on each `up`:

- topic reconciliation;
- bucket setup;
- `CREATE … IF NOT EXISTS` statements;
- Polaris bootstrap, which skips an existing realm;
- Polaris setup, which verifies existing resources and refuses to change a
  catalog whose settings differ.

## Start-up order

Compose `depends_on` conditions enforce this order:

```mermaid
flowchart LR
    PG[polaris-postgres] --> SI[polaris-db-schema-init] --> BS[polaris-bootstrap] --> PO[polaris]
    RF[rustfs] --> PO
    RF --> BI[rustfs-bucket-init]
    PO --> PS[polaris-setup]
    BI --> PS
    CH[clickhouse] --> CI[clickhouse-schema-init]
    K[kafka] --> TP[kafka-topic-provisioner]
    PS --> PC[processing-consumer]
    CI --> PC
    TP --> PC
    TP --> IN[ingestion]
    BI --> IN
    RT[redis-tenant] --> IN
    IN --> E[envoy]
```

The processing consumer starts only when Kafka, RustFS, Polaris and ClickHouse
are healthy **and** every setup job above has finished successfully. It
restarts at most 5 times on failure, so a permanent configuration error stops
it instead of looping.

## Running the stack

Prerequisites: Docker with Compose v2, and the TLS files in
`deploy/gateway/local/` (see [gateway](../gateway/README.md#local-tls-certificate)).

From the repository root:

```sh
docker compose -f deploy/local/docker-compose.yml up -d --build
docker compose -f deploy/local/docker-compose.yml ps
```

Optional Kafka UI on `127.0.0.1:8023`. Start it after the main stack, because
it joins the main stack's network:

```sh
docker compose -f deploy/local/kafka/docker-compose.yml --profile ui up -d
```

Diagnose a component:

```sh
docker compose -f deploy/local/docker-compose.yml logs -f processing-consumer
docker compose -f deploy/local/docker-compose.yml logs polaris-setup clickhouse-schema-init
```

The processing consumer logs `event batch processed` per committed batch and
`event routed to dead-letter topic` for each DLQ record.

## Sending and verifying an event

Ingestion runs in development mode: every event is attributed to tenant
`tenant-local-test`, source `source-local-test` (from
[`configs/ingestion.local.json`](../../configs/ingestion.local.json)). Change
the event `id` for each new event; re-sending an `id` is treated as a duplicate.

```sh
# 1. Send an event through Envoy (self-signed certificate, hence --insecure)
curl --insecure https://127.0.0.1:8443/v1/events \
  -H 'Content-Type: application/cloudevents+json' \
  --data-binary @examples/user-action.cloudevent.json
# Expect HTTP 202 with "ingestion_id"

# 2. ClickHouse
docker exec observa-clickhouse clickhouse-client --user observa \
  --password observa-local-clickhouse-password \
  --query "SELECT event_id, tenant_id, event_name, received_at
           FROM observa.normalized_events FINAL ORDER BY received_at DESC LIMIT 10"

# 3. Iceberg data and metadata files in RustFS
docker run --rm --network observa-local-net \
  -e AWS_ACCESS_KEY_ID=observa-local-access-key \
  -e AWS_SECRET_ACCESS_KEY=observa-local-secret-key \
  -e AWS_DEFAULT_REGION=us-east-1 \
  amazon/aws-cli:2.36.14 --endpoint-url http://rustfs:9000 \
  s3 ls --recursive s3://observa-warehouse/observa/events/

# 4. Committed offsets (LAG 0 means everything is durably processed)
docker exec observa-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group observa-processing-consumer-local

# 5. Dead-letter records, with headers
docker exec observa-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic observa.events.dlq.v1 \
  --from-beginning --property print.headers=true --timeout-ms 5000
```

Replace the passwords if you overrode the defaults.

## Configuration and credentials

| File | Used by |
|---|---|
| [`configs/ingestion.local.json`](../../configs/ingestion.local.json) | Ingestion. Compose overrides addresses with `OBSERVA_*` variables |
| [`configs/processing-consumer.local.json`](../../configs/processing-consumer.local.json) | Processing consumer |
| [`kafka/topics.yaml`](kafka/topics.yaml) | Topic provisioner (`local` environment) |
| [`clickhouse/001-normalized-events.sql`](clickhouse/001-normalized-events.sql) | ClickHouse schema job |
| [`polaris/create-polaris-schema.sql`](polaris/create-polaris-schema.sql) | Polaris schema job |
| [`polaris/setup-catalog.sh`](polaris/setup-catalog.sh) | Polaris setup job |
| [`rate-limit/config.yaml.tmpl`](rate-limit/config.yaml.tmpl) | Edge rate-limit rules |

Each credential can be overridden by an environment variable. The defaults
are for local use only:

| Variable | Default | Used for |
|---|---|---|
| `OBSERVA_RUSTFS_ACCESS_KEY` / `OBSERVA_RUSTFS_SECRET_KEY` | `observa-local-access-key` / `observa-local-secret-key` | RustFS root user (ingestion evidence, Polaris) |
| `OBSERVA_POLARIS_DB_PASSWORD` | `observa-local-polaris-db-password` | Polaris PostgreSQL |
| `OBSERVA_POLARIS_ROOT_CLIENT_ID` / `_SECRET` | `observa-local-root` / `observa-local-root-secret` | Polaris root principal (setup only) |
| `OBSERVA_POLARIS_TOKEN_SIGNING_SECRET` | `observa-local-polaris-token-signing-secret` | Polaris token signing key |
| `OBSERVA_POLARIS_PROCESSING_CLIENT_ID` / `_SECRET` | `observa-processing-consumer-local` / `observa-local-processing-secret` | The consumer's Polaris principal |
| `OBSERVA_CLICKHOUSE_PASSWORD` | `observa-local-clickhouse-password` | ClickHouse user `observa` |

Edge and tenant rate limits, JWT and TLS paths are configured with the
variables in [`.env.example`](../../.env.example). The relative TLS paths in
that file assume Compose's project directory (`deploy/local`), so pass the file
explicitly:

```sh
docker compose --env-file .env -f deploy/local/docker-compose.yml up -d
```

**Polaris access model.** The processing consumer authenticates as principal
`observa-processing-consumer`. It holds principal role `processing_consumer`,
which carries catalog role `processing_consumer_writer` on catalog
`observa_local`. That catalog role has only the privileges the consumer needs.
Storage credentials are vended by Polaris per table.

## Stopping and resetting

```sh
docker compose -f deploy/local/docker-compose.yml down       # keeps all data
docker compose -f deploy/local/docker-compose.yml down -v    # DELETES all local data volumes
```

After `down -v`, the next `up` recreates topics, buckets, the Polaris realm,
the catalog and the tables from scratch.

## Verification status

What has been checked so far:

- The Compose file validates (`docker compose config`): no cycles, no port
  conflicts, no missing dependencies.
- The processing-consumer configuration is accepted by the service's own
  loader.
- The three Go binaries build in the Dockerfile's build context.

**Not yet verified:** the stack has not been started and no event has been run
end to end. The `polaris-setup` script has not been executed. Two RustFS
behaviours are unconfirmed:

- issuing scoped credentials to Polaris (STS AssumeRole with a session policy);
- accepting writes to the Object Lock warehouse bucket.

Known issue: [`vault/docker-compose.yml`](vault/docker-compose.yml) (a
standalone Vault) uses `server -local` and `/local/null`, which appear to be
typos. It also binds the same host port as the main stack's `vault` service.
Use the main stack's Vault.
