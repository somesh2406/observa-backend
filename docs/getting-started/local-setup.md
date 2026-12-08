# Local Setup

## Prerequisites

- Go `1.27.3` for host-side Go commands (`go.work:1-3`).
- Docker Engine with Docker Compose plugin.
- `make`, `curl`, and `envsubst`.
- A JWT issuer and JWKS endpoint for successful event submission through Envoy.

## Start the integrated stack

Run these commands from the repository root:

```sh
cp .env.example .env
```

Edit `.env` to use an issuer, audience, JWKS URL/host/port, and certificate/key paths valid
for the environment. Then run:

```sh
make local-up
docker compose -f deploy/local/docker-compose.yml ps
```

`make local-up` executes `docker compose -f deploy/local/docker-compose.yml up -d --build`
(`Makefile:41-43`).

## Local ports

| Component       | Host binding                   | Purpose                                                                      |
| --------------- | ------------------------------ | ---------------------------------------------------------------------------- |
| Envoy           | `127.0.0.1:8443`               | HTTPS API entrypoint                                                         |
| Kafka           | `127.0.0.1:9092`               | Host Kafka client access                                                     |
| Edge Redis      | `127.0.0.1:6379`               | Envoy edge rate-limit counters                                               |
| Tenant Redis    | `127.0.0.1:6380`               | Ingestion tenant quota                                                       |
| Vault           | `127.0.0.1:8200`               | Local local Vault                                                            |
| RustFS S3 API   | `127.0.0.1:9000`               | Host-side S3 administration; containerized Iceberg clients use `rustfs:9000` |
| RustFS Console  | `127.0.0.1:9001`               | Local object-store administration                                            |
| Polaris REST    | `127.0.0.1:8181`               | Iceberg REST catalog                                                         |
| Polaris health  | `127.0.0.1:8182`               | Polaris health/metrics endpoint                                              |
| ClickHouse HTTP | `127.0.0.1:8123`               | Local ClickHouse administration/testing                                      |
| Query API       | through Envoy `127.0.0.1:8443` | Tenant-scoped activity and event detail; service port 8082 is private        |

The ingestion container listens on `0.0.0.0:8080` and the query API listens on `0.0.0.0:8082`
inside the Compose network; neither publishes a host port. The rate-limit service uses internal gRPC port `8081`. See `deploy/local/docker-compose.yml` for the authoritative port mappings and health checks.

## Verify

```sh
curl --insecure --fail https://127.0.0.1:8443/health/live
curl --insecure --fail https://127.0.0.1:8443/health/ready
make test-integration
```

Liveness returns `200` without checking dependencies. Ingestion readiness returns `200` only when
Kafka, tenant-quota Redis, and raw-evidence storage are reachable and the bucket has the required
versioning and default COMPLIANCE retention configuration. The Compose stack uses the internal
Redis service address `redis-tenant:6379`; the `127.0.0.1:6380` address in `.env.example` is for
running the Go process directly on the host.
The integration script checks ingestion health and verifies that an event request without a JWT
returns `401`; read-path acceptance steps are documented in
[read path acceptance](../testing/read-path-acceptance.md) (`scripts/test-integration.sh:29-34`). It does not verify a valid-token publish.

For a valid publish, set `TOKEN` to a JWT from the configured issuer and use the event example
and request shown in the root [README](../../README.md).

## Direct host development

The sample `configs/ingestion.local.json` binds to `127.0.0.1:8080`, enables unauthenticated
development identity, connects to Kafka at `127.0.0.1:9092`, and uses tenant Redis at
`127.0.0.1:6380`. Start the required Kafka and Redis services separately, then run:

```sh
make run-ingestion
```

The service still requires Redis; there is no in-memory tenant limiter in the current bootstrap.

## Stop

```sh
make local-down
```

This runs Compose `down --remove-orphans` and preserves named volumes. It does not remove Kafka
or tenant Redis data volumes (`Makefile:45-46`; `deploy/local/docker-compose.yml:275-279`).

## Processing consumer and Iceberg storage

The integrated Compose stack starts RustFS and creates the `observa-warehouse` and `observa-raw-evidence` buckets, creates the
PostgreSQL `polaris_schema`, runs the version-matched Polaris 1.8.0 Admin Tool bootstrap to create
the relational metastore tables and `POLARIS` realm, starts Polaris, bootstraps the `observa` catalog,
and then starts `processing-consumer`. These are Compose-managed one-shot steps; no manual SQL table
creation or manual `docker run` bootstrap is required.
Ingestion writes the exact HTTP event body to the versioned, COMPLIANCE-locked `observa-raw-evidence` bucket before publishing to Kafka; Kafka records carry the bucket, key, SHA-256, and byte-size headers. Ingestion readiness requires this bucket to be reachable. The consumer joins `observa-processing-v1`, validates records from `observa.events.v1`, and writes
the original event evidence to `observa.events.raw_events` as Parquet-backed Iceberg rows, then
writes the normalized projection to ClickHouse `observa.normalized_events`. In the integrated
Compose dual-sink mode, Kafka offsets are committed only after both sinks succeed (or after an
acknowledged DLQ handoff for a failed record). The standalone `configs/processing.local.json`
remains validator-only (`iceberg.enabled=false`, `dry_run=true`); Compose explicitly enables the sink.

The Iceberg writer's current snapshot-summary checkpoint merge is single-writer. Keep exactly one
processing-consumer replica until a distributed fencing protocol is added. The local Polaris and
RustFS fallback credentials are development-only; replace them in `.env` and do not expose the
services outside loopback during local development. RustFS bucket initialization enables versioning
and COMPLIANCE Object Lock. `OBSERVA_RUSTFS_RETENTION_DAYS` defaults to one day only for local
validation; production must use a legally approved retention period.

Inspect it with:

```sh
docker compose -f deploy/local/docker-compose.yml logs -f processing-consumer
docker compose -f deploy/local/docker-compose.yml exec processing-consumer wget -qO- http://127.0.0.1:8081/health/live
docker compose -f deploy/local/docker-compose.yml exec processing-consumer wget -qO- http://127.0.0.1:8081/health/ready
```

See the [processing consumer LLD](../architecture/processing-consumer-lld.md),
[Iceberg storage LLD](../architecture/iceberg-storage.md), and
[processing consumer README](../../services/processing-consumer/README.md) for ClickHouse schema,
query examples, and recovery semantics. Run the Go unit suite and the Docker-backed integration checks with Go 1.27.3.
