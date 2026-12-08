# Local Stack Runbook

## Start

From the repository root:

```sh
cp .env.example .env
```

Edit `.env` with a valid test issuer/audience/JWKS endpoint and local TLS certificate/key paths,
then:

```sh
make local-up
docker compose -f deploy/local/docker-compose.yml ps
```

## Verify

```sh
curl --insecure --fail https://127.0.0.1:8443/health/live
curl --insecure --fail https://127.0.0.1:8443/health/ready
make test-integration
```

The integration script expects `200` from both health endpoints and `401` for an event request
without a JWT (`scripts/test-integration.sh:29-34`).

## Send an authenticated event

```sh
export TOKEN='replace-with-a-valid-jwt'
curl --insecure --fail-with-body \
  -X POST https://127.0.0.1:8443/v1/events \
  -H "Authorization: Bearer ${TOKEN}" \
  -H 'Content-Type: application/cloudevents+json' \
  --data-binary @examples/user-action.cloudevent.json
```

The token must match configured issuer/audience and include string `tenant_id` and `source_id`
claims. The example file must validate against the currently checked-in event contract. A successful
response includes a versioned raw-evidence object reference and SHA-256 digest; the Kafka record
contains the same reference in trusted headers. This confirms ingestion acceptance only. Wait for
the processing consumer to complete both sink writes, then verify the event in Iceberg and ClickHouse
using the queries in the [processing consumer README](../../services/processing-consumer/README.md#query-and-verification).

## Inspect logs and services

```sh
docker compose -f deploy/local/docker-compose.yml ps
make local-logs
docker compose -f deploy/local/docker-compose.yml logs --tail=100 ingestion
docker compose -f deploy/local/docker-compose.yml logs --tail=100 rustfs rustfs-bucket-init
docker compose -f deploy/local/docker-compose.yml logs --tail=100 processing-consumer
docker compose -f deploy/local/docker-compose.yml logs --tail=100 envoy
docker compose -f deploy/local/docker-compose.yml logs --tail=100 ratelimit
docker compose -f deploy/local/docker-compose.yml logs --tail=100 kafka-topic-provisioner
```

Check Redis independently:

```sh
docker compose -f deploy/local/docker-compose.yml exec redis-edge redis-cli ping
docker compose -f deploy/local/docker-compose.yml exec redis-tenant redis-cli ping
```

Each successful Redis ping returns `PONG`. The processing consumer's liveness and readiness checks (Kafka plus the enabled Iceberg catalog/table and ClickHouse table) run inside its container because its health port is not host-published:

```sh
docker compose -f deploy/local/docker-compose.yml exec processing-consumer wget -qO- http://127.0.0.1:8081/health/live
docker compose -f deploy/local/docker-compose.yml exec processing-consumer wget -qO- http://127.0.0.1:8081/health/ready
```

The integrated Compose processing consumer runs with `dry_run=false` and dual-sink mode enabled. It writes each validated batch to Iceberg first and ClickHouse second; source offsets are committed only after both sinks succeed. Permanent or exhausted transient failures are handed to the DLQ, and the source offset advances only after the DLQ broker acknowledges that handoff. The standalone `configs/processing.local.json` remains validator-only (`dry_run=true`, Iceberg disabled).

## Stop and preserve data

```sh
make local-down
```

This removes Compose containers/networks but preserves named volumes. To intentionally remove all local persistent data—including Kafka, tenant Redis, RustFS Iceberg
objects, and Polaris PostgreSQL catalog metadata—use the destructive command below:

```sh
docker compose -f deploy/local/docker-compose.yml down --volumes --remove-orphans
```

## Run tests

```sh
make check
make test-integration
```

`make check` runs Go tests across the shared contract, ingestion, and processing-consumer modules, `go vet`, and JSON Schema validation. `make test-integration` starts
the stack and runs the smoke test (`Makefile:19-22`, `51-52`).

## Iceberg catalog bootstrap troubleshooting

Polaris 1.8.x requires an explicit, version-matched Admin Tool bootstrap after the PostgreSQL schema
exists and before the Polaris server starts. Compose first runs `polaris-schema-init` to ensure the
schema exists even when reusing an older PostgreSQL volume, then runs `polaris-bootstrap` automatically.

```sh
docker compose -f deploy/local/docker-compose.yml logs --no-color polaris-db polaris-schema-init polaris-bootstrap polaris
docker compose -f deploy/local/docker-compose.yml logs --no-color polaris-catalog-init
```

If the OAuth token endpoint reports `relation "entities" does not exist`, the Polaris relational
schema bootstrap did not complete. Inspect `polaris-bootstrap` first. Do not create Polaris tables
manually, and do not remove the PostgreSQL volume as a first troubleshooting step.
