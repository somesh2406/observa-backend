# Observa

Observa is an event-ingestion and downstream event-persistence platform for banking and fintech
applications. The current repository contains an Envoy edge gateway configuration, a Go ingestion
service, a Kafka topic provisioner, an independent Go processing consumer, a separate Go query API,
local infrastructure, and implementation and operational documentation.

The ingestion API accepts one CloudEvents 1.0 structured JSON event per HTTP request, validates the
Observa v1 profile, applies a tenant quota, stores the exact request bytes in RustFS raw-evidence
storage, and publishes the original event bytes with trusted metadata to Kafka. The processing
consumer validates the Kafka record and writes to Iceberg and ClickHouse in that order when the
local dual-sink configuration is enabled.

## Current implementation

Implemented in the repository:

- Envoy TLS termination, JWT validation, trusted tenant/source claim forwarding, and a shared edge
  rate limit backed by a dedicated Redis instance.
- Ingestion HTTP handling, strict CloudEvents profile validation, tenant-specific Redis quotas,
  byte-preserving RustFS evidence storage with versioned COMPLIANCE Object Lock objects, and Kafka
  publication with trusted metadata headers.
- Catalogue-driven Kafka topic provisioning for the event and DLQ topics.
- Vault KV v2 integration for ingestion and processing-consumer Kafka credentials when enabled.
- A separate franz-go processing-consumer with consumer groups, trusted-record validation,
  bounded retries, permanent/transient failure classification, acknowledged DLQ handoff, health
  endpoints, graceful shutdown, and guarded manual offset commits.
- Iceberg/Parquet raw-event persistence through Apache Polaris, with logical-event deduplication
  and snapshot-summary Kafka checkpoint recovery.
- ClickHouse normalized-event projection. In dual-sink mode the consumer writes Iceberg first and
  ClickHouse second, and commits the source Kafka offset only after both sinks succeed (or after an
  acknowledged DLQ handoff for a failed record).
- A separate read-only Go query API for tenant-scoped application activity, user activity, session timelines, and event detail, with logical deduplication and keyset pagination.
- A local Docker Compose environment with Envoy, Kafka, separate edge/tenant Redis, RustFS,
  PostgreSQL-backed Polaris, ClickHouse, Vault, topic provisioning, and both application services.

Important implementation limits:

- Delivery is at-least-once; this is not a distributed exactly-once transaction.
- The Iceberg snapshot-summary checkpoint protocol is single-writer. Run exactly one processing-
  consumer replica with the current implementation; horizontal scaling is not safe yet.
- The repository does not include an Iceberg-to-ClickHouse rebuild/reconciliation worker, an
  operator-facing DLQ replay/redrive command, distributed writer fencing, full-text Event Search,
  multi-event investigation workflows, historical analytics rollups, or a query UI. Prometheus
  metrics and OpenTelemetry tracing are also not implemented.
- A local Compose stack and its single-node dependencies are development infrastructure, not a
  production deployment specification.

## End-to-end flow

```text
Client
  | HTTPS POST /v1/events + JWT
  v
Envoy
  |-- JWT validation and tenant/source claim mapping
  |-- shared edge rate limit --> rate-limit service --> redis-edge
  v
Ingestion service
  |-- CloudEvents / Observa v1 validation
  |-- tenant quota --> redis-tenant
  |-- exact request bytes --> RustFS raw-evidence bucket
  |-- original event + trusted headers --> Kafka: observa.events.v1
  v
Processing consumer group: observa-processing-v1
  |-- validate CloudEvents and trusted Kafka metadata
  |-- verify raw-evidence reference against Kafka value
  |-- append raw event/provenance --> Iceberg via Polaris + RustFS
  |-- write normalized projection --> ClickHouse
  |-- commit Kafka offset after configured durable sink(s) succeed
  `-- permanent/exhausted failure --> DLQ acknowledgement --> source offset commit

Read path (separate service):
Client + JWT --> Envoy (verify tenant claim) --> Query API --> ClickHouse logical projection
```

The ingestion response is `202 Accepted` only after raw evidence has been stored and Kafka confirms
publication. It does not mean downstream processing has completed or that the event is query-visible.
In the local dual-sink deployment, processing completes only after both Iceberg and ClickHouse
writes succeed. The source Kafka offset is committed after that boundary. A failed dual-sink record
is retried and, after bounded retries, handed to the DLQ; DLQ publication must be acknowledged
before the source offset can advance.

The consumer's logical event identity is based on trusted tenant/source identity plus CloudEvents
`source` and `id`. Iceberg snapshot metadata also records source topic/partition progress so a crash
after the Iceberg commit but before Kafka offset commit can be recovered without appending the same
source records again. ClickHouse uses a stable Kafka-batch insert token and a logical dedup key;
physical retry rows can still occur, so analytical reads must use the documented logical projection.

## Quickstart

### Prerequisites

- Go toolchain `1.27.3` for local Go commands (`go.work`).
- Docker Engine and the Docker Compose plugin.
- `make`, `curl`, and `envsubst`.
- A reachable OIDC issuer that issues JWTs with string `tenant_id` and `source_id` claims, plus a
  JWKS endpoint, when testing authenticated ingestion through Envoy.

### Start the stack

```sh
cp .env.example .env
# Set JWT issuer/audience/JWKS values and gateway TLS certificate/key paths in .env.
make local-up
```

Set `TOKEN` to a valid JWT from the configured issuer and submit a valid event:

```sh
export TOKEN='replace-with-a-valid-jwt'
curl --fail-with-body --insecure \
  -X POST 'https://127.0.0.1:8443/v1/events' \
  -H "Authorization: Bearer ${TOKEN}" \
  -H 'Content-Type: application/cloudevents+json' \
  --data-binary @examples/user-action.cloudevent.json
```

A successful response is `202` and includes `status`, event `id`, `ingestion_id`, `received_at`,
and the versioned raw-evidence reference (`bucket`, `key`, `version_id`, `sha256`, `size`). This is
the ingestion acceptance boundary, not downstream completion. Wait for consumer processing before
querying Iceberg and ClickHouse. See [local setup](docs/getting-started/local-setup.md) and the
[ClickHouse verification instructions](services/processing-consumer/README.md#query-and-verification)
for the complete workflow.

Stop the stack with:

```sh
make local-down
```

`make test-integration` is a smoke test. It checks service health and verifies that an event request
without a JWT is rejected; it does not mint a valid JWT or prove a successful authenticated
end-to-end dual-sink write.

## Repository layout

- `libs/` — shared Go libraries, currently the CloudEvents profile validator.
- `services/` — ingestion, Kafka topic provisioner, and processing-consumer Go modules.
- `deploy/` — local Compose infrastructure, Envoy configuration, and Gateway API templates.
- `configs/` — ingestion and processing-consumer local configuration.
- `schemas/` — JSON Schemas for the CloudEvents envelope and Observa event data.
- `examples/` — valid producer event example.
- `scripts/` — schema validation, integration smoke test, and local Vault setup.
- `tests/` — shared event-contract fixture corpus.
- `docs/` — architecture, decisions, contracts, configuration, runbooks, and test plans.

## Documentation entry points

- [Architecture overview](ARCHITECTURE.md)
- [High-level design](docs/architecture/hld.md)
- [Documentation index](docs/README.md)
- [Local setup](docs/getting-started/local-setup.md)
- [Configuration reference](docs/getting-started/configuration.md)
- [HTTP APIs](docs/reference/api.md)
- [Read path HLD](docs/architecture/read-path-hld.md)
- [ClickHouse read path LLD](docs/architecture/read-path-clickhouse-lld.md)
- [Query API implementation notes](services/query-api/README.md)
- [Processing consumer implementation notes](services/processing-consumer/README.md)
- [Processing consumer low-level design](docs/architecture/processing-consumer-lld.md)
- [Iceberg storage design](docs/architecture/iceberg-storage.md)
- [Raw evidence storage design](docs/architecture/raw-evidence-storage.md)
- [Kafka design](docs/architecture/kafka.md)
- [Operations runbooks](docs/operations/runbook-local.md)
- [ADR index](docs/adr/README.md)

## Deferred capabilities

- Automated Iceberg-to-ClickHouse reconciliation/rebuild and repair execution.
- Operator-facing DLQ replay/redrive tooling and authorization workflow.
- Distributed Iceberg writer fencing and horizontal processing-consumer scaling.
- Full-text Event Search, multi-event investigation workflows, historical analytics rollups, and query UI.
- Prometheus metrics, OpenTelemetry tracing, and production lag/throughput dashboards.
