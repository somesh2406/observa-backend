# Engineering Baseline

## Repository modules

The Go workspace contains four modules:

- `libs/eventcontract` — shared CloudEvents/Observa v1 decoding and validation.
- `services/ingestion` — HTTP ingestion API, tenant quota, raw-evidence storage, Kafka producer,
  topic catalogue/provisioner, and ingestion bootstrap.
- `services/processing-consumer` — Kafka consumer-group runtime, validation, retry/DLQ handling,
  Iceberg writer, ClickHouse writer, health server, and independent bootstrap.
- `services/query-api` — read-only tenant-scoped ClickHouse activity and event-detail APIs.

The workspace and module boundaries are declared in `go.work`. The modules currently target the Go
`1.27.3` toolchain. The local Compose stack is defined in `deploy/local/docker-compose.yml`; Envoy
configuration and Gateway API templates are under `deploy/gateway/`.

## Runtime components

- Ingestion HTTP service: `services/ingestion/cmd/ingestion/main.go`.
- Kafka topic provisioner: `services/ingestion/cmd/kafka-topic-provisioner/main.go`.
- Shared event contract: `libs/eventcontract/event.go` and `schemas/`.
- Plain Envoy local gateway: `deploy/gateway/envoy.yaml`.
- Gateway API resource templates: `deploy/gateway/*.yaml.tmpl`.
- Processing consumer: `services/processing-consumer/cmd/processing-consumer/main.go`.
- Iceberg storage: `services/processing-consumer/internal/icebergstore/`.
- ClickHouse projection writer: `services/processing-consumer/internal/clickhousestore/`.
- ClickHouse read repository and HTTP API: `services/query-api/internal/`.
- Local infrastructure and SQL bootstrap: `deploy/local/`.

## Validation commands

Run from the repository root with the required Go toolchain installed:

```sh
make test
make test-race
make vet
make schema-check
make check
```

`make check` runs unit tests, `go vet`, and JSON Schema/shared contract fixture validation. The
Kafka and storage integration tests are opt-in and require their respective services and
`OBSERVA_*_INTEGRATION_*` environment variables. The local Compose smoke test is available through
`make test-integration`; it checks health and rejection of an unauthenticated request, but does not
prove a successful authenticated dual-sink write.

## Runtime and correctness constraints

- Ingestion acknowledgement is at-least-once and is not a cross-system transaction.
- The processing consumer's dual-sink path writes Iceberg before ClickHouse and commits source
  offsets only after both succeed.
- The Iceberg snapshot-summary checkpoint merge is single-writer. Do not run multiple processing-
  consumer replicas with the current implementation.
- The ClickHouse insert deduplication window is bounded; analytical consumers must use the logical
  `(tenant_id, dedup_key)` projection described in the consumer documentation.
- The local Compose stack uses single-node/development infrastructure and is not a production
  deployment topology.

## Not implemented in the current source tree

- Automated Iceberg-to-ClickHouse reconciliation/rebuild worker.
- Operator-facing DLQ replay/redrive command and authorization workflow.
- Distributed Iceberg writer fencing and horizontal processing-consumer scaling.
- Full-text Event Search, multi-event investigation workflows, historical analytics rollups, and query UI.
- OpenTelemetry instrumentation, Prometheus metrics, and production dashboards.
