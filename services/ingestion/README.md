# Ingestion Service

Accepts events over HTTP, stores the exact request bytes as raw evidence, and
publishes the event to Kafka. A `202 Accepted` response means both the evidence
object and the Kafka record were acknowledged.

This Go module also contains the [Kafka topic provisioner](#kafka-topic-provisioner).

- [API](#api)
- [Request processing](#request-processing)
- [Configuration](#configuration)
- [Running and testing](#running-and-testing)
- [Code layout](#code-layout)
- [Kafka topic provisioner](#kafka-topic-provisioner)

## API

### `POST /v1/events`

| Requirement | Value |
|---|---|
| `Content-Type` | `application/cloudevents+json` |
| Body | One event that satisfies the [event contract](../../docs/data-contracts.md#1-event-http-request-body), at most `http.max_body_bytes` (default 1 MiB) |
| Identity (production) | `X-Observa-Tenant` and `X-Observa-Source` headers, set by the gateway from validated JWT claims |

Success (`202 Accepted`):

```json
{
  "status": "accepted",
  "id": "<event id>",
  "ingestion_id": "<32 hex characters>",
  "received_at": "2026-12-01T10:00:01.123456789Z"
}
```

Errors return `{"code": "...", "message": "..."}`:

| Status | `code` | Meaning | Client action |
|---|---|---|---|
| 400 | `invalid_request_body`, `invalid_event` | Unreadable body, empty body, or contract violation | Fix the event |
| 401 | `missing_trusted_identity` | Tenant/source identity headers missing | Fix authentication |
| 413 | `request_too_large` | Body exceeds the limit | Reduce the payload |
| 415 | `unsupported_media_type` | Wrong `Content-Type` | Fix the header |
| 429 | `tenant_rate_limit_exceeded` | Tenant quota exhausted | Back off and retry |
| 503 | `rate_limiter_unavailable`, `evidence_storage_unavailable`, `evidence_persistence_failed`, `publication_unconfirmed` | A dependency did not confirm | Retry with the **same** event `id` |
| 500 | `internal_error` | Unexpected error | Retry |

A `503` after evidence storage can mean Kafka received the record but the
acknowledgement was lost. Retrying with the same `id` is safe because
downstream storage deduplicates by event identity.

### Health

| Endpoint | Returns `200` when |
|---|---|
| `GET /health/live` | The process is serving HTTP |
| `GET /health/ready` | Kafka responds, the evidence bucket has Object Lock `COMPLIANCE` with default retention, and the tenant-quota Redis responds |

## Request processing

Steps run in this order; the first failure ends the request
(`internal/ingestion/handler.go`):

1. **Media type and size.** Check `Content-Type` and the body limit.
2. **Contract validation.** Validate with [`libs/eventcontract`](../../libs/eventcontract/README.md).
3. **Resolve identity.** In production, read the identity headers. In
   development mode, use the configured tenant and source instead.
4. **Tenant quota.** Apply a Redis fixed-window counter per tenant. The key is
   `observa:ingestion:tenant-limit:v1:<sha256(tenant)>`, so raw tenant ids are
   never stored in Redis. If Redis is unavailable, the request is rejected
   (fail closed).
5. **Raw evidence.** Store the body with SigV4 `PutObject` to an S3-compatible
   bucket; see [evidence object](../../docs/data-contracts.md#2-raw-evidence-object).
6. **Publish.** Produce to Kafka synchronously with `acks=all` and an
   idempotent producer; see [Kafka record](../../docs/data-contracts.md#3-kafka-event-record).
7. Respond `202`.

Evidence storage is mandatory in practice. With `evidence_storage.enabled=false`
the service starts, but readiness fails and every request returns `503`.

## Configuration

Configuration is loaded from, in order of precedence:

1. Environment variables: `OBSERVA_` plus the key path in upper case with `.`
   replaced by `_` (for example `OBSERVA_KAFKA_BROKERS`, `OBSERVA_HTTP_ADDRESS`).
2. The JSON file given by `-config`, `OBSERVA_CONFIG_FILE`, or
   `./configs/ingestion.local.json`.
3. Built-in defaults.

Unknown keys are rejected. Local file: [`configs/ingestion.local.json`](../../configs/ingestion.local.json).

| Section | Keys | Notes |
|---|---|---|
| `service`, `environment` | | `environment` is required; `development` relaxes some rules below |
| `http` | `address`, `read_header_timeout` (5s), `read_timeout` (15s), `write_timeout` (15s), `idle_timeout` (60s), `shutdown_timeout` (15s), `publish_timeout` (5s), `max_body_bytes` (1 MiB, max 16 MiB) | `publish_timeout` bounds the evidence write and the Kafka publish separately |
| `development` | `allow_unauthenticated`, `tenant_id`, `source_id` | Only allowed with `environment=development` |
| `kafka` | `brokers`, `topic`, `delivery_timeout` (5s), `sasl_mechanism` (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`), `tls`, `username_secret_key`, `password_secret_key` | `PLAIN` requires `tls`. SASL requires Vault |
| `vault` | `enabled`, `address`, `kv_v2_path`, `token_env` (`VAULT_TOKEN`), `request_timeout` (3s), `skip_tls_verify` | Used only to load Kafka SASL credentials. `skip_tls_verify` is development-only |
| `tenant_rate_limit` | `requests`, `window`, `redis_address`, `redis_username_env`, `redis_password_env`, `redis_db`, `redis_tls`, `dial_timeout` (2s) | |
| `evidence_storage` | `enabled`, `endpoint`, `region`, `bucket`, `access_key_env`, `secret_key_env`, `request_timeout` (5s) | `endpoint` must be HTTPS outside development |
| `logger` | `level` (`info`), `format` (`json`), `add_source` | |

Secrets are read from the environment variables named by the `*_env` keys, or
from Vault.

## Running and testing

```sh
# Unit tests
go test ./...

# Run against the local infrastructure (Kafka, Redis, RustFS published on 127.0.0.1)
go run ./cmd/ingestion -config ../../configs/ingestion.local.json
```

In Docker Compose the service runs from the `ingestion` target of the root
[`Dockerfile`](../../Dockerfile); see [deploy/local](../../deploy/local/README.md).

On `SIGINT` or `SIGTERM` the server stops accepting connections and waits up to
`http.shutdown_timeout` for in-flight requests to finish.

## Code layout

| Package | Responsibility |
|---|---|
| `cmd/ingestion` | Entry point |
| `internal/config` | Loading, environment binding, validation |
| `internal/platform/bootstrap` | Dependency wiring, HTTP server lifecycle |
| `internal/ingestion` | HTTP handlers and routes |
| `internal/evidence` | S3-compatible raw-evidence store with SigV4 signing |
| `internal/publisher` | Kafka producer and record headers |
| `internal/ratelimit` | Redis tenant quota |
| `internal/secrets` | Vault KV v2 client |
| `internal/kafkatopics`, `cmd/kafka-topic-provisioner` | Topic provisioner |

## Kafka topic provisioner

A one-shot job that makes the Kafka cluster match a declarative topic catalogue,
then exits. It runs as the `kafka-topic-provisioner` Compose service, built from
the `topic-provisioner` Dockerfile target.

| Environment variable | Required | Meaning |
|---|---|---|
| `KAFKA_BROKERS` | yes | Comma-separated `host:port` list |
| `KAFKA_TOPIC_CATALOG` | yes | Path to the catalogue YAML |
| `OBSERVA_ENVIRONMENT` | yes | Which `environments.<name>` section to apply |
| `KAFKA_TLS` | no | `true` to use TLS |
| `KAFKA_SASL_MECHANISM`, `KAFKA_USERNAME`, `KAFKA_PASSWORD` | no | All three or none |

Behaviour for each topic in the catalogue:

- Creates the topic if it is missing.
- Waits until every partition has its expected replicas.
- Updates topic configs (cleanup policy, compression, max message size,
  retention, `min.insync.replicas`) to match the catalogue, then verifies them.
- **Fails** on partition-count or replication-factor drift. These are never
  changed automatically.
- Retries transient errors; authentication and authorization errors fail
  immediately.

Catalogue format: [`deploy/local/kafka/topics.yaml`](../../deploy/local/kafka/topics.yaml)
(`apiVersion: observa.io/v1`, `kind: KafkaTopicCatalogue`).
