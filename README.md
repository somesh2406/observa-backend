# Observa Backend

Observa collects product and business events from client applications and stores
them durably for analysis. This repository contains the server side: the edge
gateway, the ingestion API, the event pipeline, the storage sinks and a
read-only query API.

## What is implemented

| Component | Location | Purpose |
|---|---|---|
| Edge gateway | [`deploy/gateway`](deploy/gateway/README.md) | Envoy: TLS termination, routing, edge rate limit |
| Ingestion service | [`services/ingestion`](services/ingestion/README.md) | `POST /v1/events`: validates events, stores raw evidence, publishes to Kafka |
| Kafka topic provisioner | [`services/ingestion`](services/ingestion/README.md#kafka-topic-provisioner) | Creates and verifies Kafka topics from a declarative catalogue |
| Processing consumer | [`services/processing-consumer`](services/processing-consumer/README.md) | Consumes Kafka, writes events to Iceberg and ClickHouse, routes bad records to a DLQ |
| Query service | [`services/observa-query-service`](services/observa-query-service/README.md) | `GET /api/v1/actors`, `GET /api/v1/sessions`, `GET /api/v1/dashboard/overview`: read-only actor and session journeys and dashboard aggregates from ClickHouse |
| Event contract library | [`libs/eventcontract`](libs/eventcontract/README.md) | Go implementation of the Observa CloudEvents v1 profile |
| Event contract schemas | [`schemas`](schemas) | JSON Schemas for the same contract |
| Local environment | [`deploy/local`](deploy/local/README.md) | Docker Compose stack for the complete pipeline |

Current limitations are listed under
[Known gaps](docs/architecture.md#known-gaps).

## How it fits together

```mermaid
flowchart LR
    C[Client] -->|HTTPS| E[Envoy gateway]
    E --> I[Ingestion service]
    I -->|raw request bytes| R[(RustFS<br/>raw evidence)]
    I -->|observa.events.v1| K[(Kafka)]
    K --> P[Processing consumer]
    P --> IC[(Iceberg table<br/>Polaris catalog + RustFS)]
    P --> CH[(ClickHouse)]
    P -->|permanent failures| D[(observa.events.dlq.v1)]
    E -->|GET /api/v1/*| Q[Query service]
    Q -->|read-only| CH
```

See [docs/architecture.md](docs/architecture.md) for the full design.

## Documentation

| Read this | When you need to |
|---|---|
| [Architecture](docs/architecture.md) | Understand the components, data flow, guarantees and design decisions |
| [Data contracts](docs/data-contracts.md) | Produce or consume events, Kafka records, stored tables or query API responses |
| [Local environment](deploy/local/README.md) | Run the full stack on your machine |
| Service READMEs (table above) | Configure, run, test or change one component |

## Repository layout

```text
configs/               Local configuration files for the services
deploy/gateway/        Envoy configuration and Kubernetes Gateway API templates
deploy/local/          Docker Compose environment and its init assets
examples/              Example event payloads
libs/eventcontract/    Event contract library (Go module)
schemas/               Event contract JSON Schemas
scripts/               Schema validation and integration test scripts
services/ingestion/    Ingestion API and Kafka topic provisioner (Go module)
services/processing-consumer/  Kafka-to-Iceberg/ClickHouse consumer (Go module)
services/observa-query-service/  Read-only actor/session query API (Go module)
tests/fixtures/        Contract test cases shared by the schema validator
Dockerfile             Multi-stage build for all Go binaries
go.work                Go workspace tying the four modules together
```

## Quick start

Prerequisites: Docker with Compose v2, and Go 1.27.3 for local builds and tests.

```sh
# Run the full pipeline locally (see deploy/local/README.md first)
docker compose -f deploy/local/docker-compose.yml up -d --build

# Build and test a Go module
cd services/processing-consumer && go build ./... && go test ./...
```

## Development conventions

- **Go workspace.** `go.work` contains every module. A Docker build must copy all
  of them; see the `build-base` stage in the [`Dockerfile`](Dockerfile).
- **Configuration.** Each service reads a JSON file from [`configs/`](configs)
  and accepts environment overrides. Secrets are never stored in these files;
  they are referenced by environment-variable name.
- **Contract changes.** The Go library and the JSON Schemas describe the same
  contract and must change together. Run `python scripts/validate_event_schemas.py`
  after editing either (install `requirements-dev.txt` first).
