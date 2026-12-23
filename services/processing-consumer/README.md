# Processing Consumer

Consumes accepted events from Kafka (`observa.events.v1`) and persists them to
an Apache Iceberg table (through a Polaris REST catalog) and to ClickHouse.
Records that can never be processed go to a dead-letter topic. Offsets are
committed only after durable processing.

- [Processing model](#processing-model)
- [Failure classification](#failure-classification)
- [Time budgets](#time-budgets)
- [Configuration](#configuration)
- [Sink details](#sink-details)
- [Health and lifecycle](#health-and-lifecycle)
- [Running and testing](#running-and-testing)
- [Code layout](#code-layout)

## Processing model

```mermaid
flowchart TD
    A[Poll Kafka] --> B{For each partition, in offset order}
    B --> C[Validate each record]
    C -->|valid| D[Add to batch]
    C -->|invalid| E[Flush batch, then process the record alone]
    D --> F[Write batch: Iceberg, then ClickHouse]
    F -->|success| G[Commit last offset of the batch]
    F -->|permanent error| H[Process each record of the batch alone]
    F -->|transient error, retries exhausted| X[Stop; nothing committed]
    E --> I{Record result}
    H --> I
    I -->|success| J[Commit record offset]
    I -->|permanent| K[Publish to DLQ, wait for ack, commit]
```

- **Validation** runs before any write. A record is valid only if all of these
  hold:
  - it satisfies the event contract and is valid UTF-8;
  - the required `observa_*` headers are present, appear once each, and are
    valid UTF-8;
  - the contract version is `1`;
  - the Kafka key equals `tenant:source[:session]`;
  - it meets every ClickHouse column constraint, such as the `DateTime64(9)`
    range.
- **Batches** never cross an invalid record, so partition order is preserved.
- **Writes** go to Iceberg first, then ClickHouse. A failed batch is replayed
  as a whole with the same boundaries. Iceberg skips events it already holds,
  and ClickHouse receives the same insert deduplication token.
- **Commits** are synchronous, one per batch or per isolated record. They run
  only after the work is durable or the DLQ broker has acknowledged.
- Delivery is **at-least-once**. Nothing is exactly-once across the two sinks.

Record formats: [data contracts](../../docs/data-contracts.md).

## Failure classification

| Class | Behaviour | Sources |
|---|---|---|
| **Permanent** | No retry. In a batch, triggers per-record isolation. For a single record: DLQ, then commit | Contract/header/key/UTF-8 violations; evidence size or SHA-256 mismatch; values ClickHouse cannot store; Iceberg record errors (`icebergstore.ErrInvalidRecord`) |
| **Transient** | Retried with exponential backoff and jitter. When retries are exhausted, the consumer stops; **nothing is committed and nothing goes to the DLQ** | Network errors, timeouts, ClickHouse 5xx/408/425/429, Polaris 5xx and commit conflicts, S3 5xx/throttling/`ExpiredToken`/`NoSuchKey`, OAuth token-endpoint errors |
| **Fatal** | Stop immediately, no commit | ClickHouse 3xx/4xx except 408/425/429; Polaris 401/403 and missing table/namespace; S3 `AccessDenied`, `InvalidAccessKeyId`, `SignatureDoesNotMatch`, `AuthorizationHeaderMalformed`, `AllAccessDisabled`, `NoSuchBucket`, `InvalidBucketName` or HTTP 401/403; TLS certificate failures; incompatible Iceberg table schema |

ClickHouse HTTP 400 is fatal by design. The status alone cannot tell bad row
data from a schema problem, and data problems are already rejected during
validation.

When the consumer stops, the process exits non-zero. On restart it replays
from the last committed offset.

## Time budgets

| Bound | Setting |
|---|---|
| One processing attempt (Iceberg + ClickHouse) | `consumer.attempt_timeout` |
| One DLQ publication | `consumer.attempt_timeout` (also the Kafka delivery timeout) |
| One offset commit | `consumer.attempt_timeout` |
| One ClickHouse HTTP request | `clickhouse.request_timeout` (≤ attempt timeout) |

The worst case for one unit of work (a batch, or one record with its DLQ
publication) is:

```text
max_attempts × attempt_timeout + Σ backoffs + 2 × attempt_timeout
```

Startup requires this to be at most `consumer.rebalance_timeout` and
`http.shutdown_timeout`.

Within one poll, a new unit starts only if it can still finish before
`rebalance_timeout`. The first unit of every poll always starts. When a unit
is deferred, its partition and every later partition of that poll are rewound
(`SetOffsets`) and fetched again. Nothing is skipped or committed early.

A commit that times out is reported as failed, never as successful: the broker
outcome is unknown, so the records may be processed again.

## Configuration

The JSON file path comes from `-config` or `OBSERVA_PROCESSING_CONSUMER_CONFIG`.
Unknown keys and trailing data are rejected. Local file:
[`configs/processing-consumer.local.json`](../../configs/processing-consumer.local.json).

| Section | Key | Rule |
|---|---|---|
| | `service`, `environment` | Required. `development` permits plain HTTP endpoints and `vault.skip_tls_verify` |
| `http` | `address` | `host:port` of the health server |
| | `read_header_timeout`, `shutdown_timeout` | Positive. Shutdown must cover the unit budget |
| `kafka` | `brokers` | `host:port` list |
| | `sasl_mechanism` | `""`, `PLAIN` (needs `tls`), `SCRAM-SHA-256`, `SCRAM-SHA-512` |
| | `username`, `password_env`, `tls` | Credentials when SASL is used without Vault |
| `vault` | `enabled`, `address`, `kv_v2_path`, `token_env`, `request_timeout`, `username_secret_key`, `password_secret_key`, `skip_tls_verify` | Loads Kafka SASL credentials only; requires `sasl_mechanism`. `VAULT_SKIP_VERIFY` in the environment is ignored |
| `iceberg` | `enabled`, `catalog_uri`, `catalog_name`, `warehouse`, `namespace`, `table`, `client_id`, `client_secret_env`, `s3_bucket` | All required when enabled. `warehouse` is the Polaris catalog name |
| `clickhouse` | `enabled`, `endpoint`, `database`, `table`, `username`, `password_env`, `request_timeout`, `max_batch_rows` (1–100000) | Requires Iceberg. `database` and `table` must be simple SQL identifiers. `auto_create` is accepted and ignored |
| `consumer` | `group_id`, `topics`, `client_id`, `dlq_topic` | `dlq_topic` is required unless `dry_run`, and must not be an input topic |
| | `min_fetch_bytes`, `max_fetch_bytes`, `max_fetch_partition_bytes`, `max_concurrent_fetches` (1–16) | min ≤ partition ≤ max |
| | `session_timeout`, `heartbeat_interval`, `rebalance_timeout`, `fetch_max_wait` | Heartbeat < session |
| | `start_offset` | `earliest` or `latest` (used only without a committed offset) |
| | `max_attempts` (1–10), `retry_initial_backoff`, `retry_max_backoff` (≤ 5m) | |
| | `attempt_timeout` | **Required**, at least `1s` |
| | `dry_run` | Validate only; never commits. Not allowed with an enabled sink |
| `logger` | `level`, `format`, `add_source` | |

Rules across sections:

- At least one sink is required unless `dry_run` is set.
- Outside `development`, the Vault, ClickHouse and Polaris endpoints must use
  HTTPS.

**Secrets** are read from the environment variables named by
`client_secret_env`, `password_env` and `token_env`. They are never logged.

**Environment overrides** use `OBSERVA_PROCESSING_` plus a name per key, for
example:

- `OBSERVA_PROCESSING_KAFKA_BROKERS` (comma-separated)
- `OBSERVA_PROCESSING_KAFKA_TOPICS`
- `OBSERVA_PROCESSING_ICEBERG_CLIENT_ID`
- `OBSERVA_PROCESSING_CLICKHOUSE_ENDPOINT`
- `OBSERVA_PROCESSING_ATTEMPT_TIMEOUT`
- `OBSERVA_PROCESSING_MAX_ATTEMPTS`

`OBSERVA_ENVIRONMENT` overrides `environment`. The full list is in `applyEnv`
in `internal/config/config.go`.

## Sink details

### Iceberg / Polaris

- **Authentication.** Uses OAuth client credentials (`client_id` + secret) with
  scope `PRINCIPAL_ROLE:ALL` and header `Polaris-Realm: POLARIS`. Tokens are
  refreshed automatically by iceberg-go.
- **Storage credentials.** Requests
  `X-Iceberg-Access-Delegation: vended-credentials`, so S3 access uses
  short-lived credentials issued by Polaris per table. The consumer holds no
  storage keys.
- **Startup.** Creates the namespace and table if missing (location
  `s3://<s3_bucket>/<namespace>/<table>`), adds any missing raw-evidence
  columns, and verifies the table schema.
- **Writes.** Each batch loads the table, validates evidence, scans existing
  `dedup_key` values, and appends only new events in one snapshot.
- **Polaris privileges required:**
  - `NAMESPACE_LIST`, `NAMESPACE_CREATE`
  - `TABLE_LIST`, `TABLE_CREATE`
  - `TABLE_WRITE_PROPERTIES`, `TABLE_WRITE_DATA`

### ClickHouse

- **Inserts.** `INSERT … FORMAT JSONEachRow` over HTTP with basic
  authentication, chunked by `max_batch_rows`.
- **Deduplication token.** Each chunk carries an `insert_deduplication_token`
  derived from its Kafka coordinates, so retrying an identical chunk is
  idempotent.
- **Readiness.** The table must exist; readiness runs `SELECT 1 FROM <table> LIMIT 0`.
- **Error bodies.** Response bodies are never included in errors or logs.

### Dead-letter topic

Original key, value, timestamp and headers are preserved and `observa_dlq_*`
metadata is added; see [dead-letter record](../../docs/data-contracts.md#4-dead-letter-record).
The publish waits for acknowledgement from all in-sync replicas. No tooling in
this repository replays DLQ records.

## Health and lifecycle

| Endpoint | Returns `200` when |
|---|---|
| `GET /health/live` | Always, while the process runs |
| `GET /health/ready` | The consumer is not stopping and Kafka, the DLQ producer, the Iceberg table and the ClickHouse table all respond (2s timeout) |

**Startup.** Configuration and the time budget are validated before any
network call. Resources are created in order: Iceberg, ClickHouse, DLQ, then
Kafka. A failure releases everything created so far.

**Graceful shutdown** (`SIGINT`/`SIGTERM`):

1. Polling stops.
2. The unit of work in progress finishes; units not yet started are deferred.
3. The health server stops, then dependencies close.

**Forced shutdown.** If draining exceeds `http.shutdown_timeout`, in-flight
work is cancelled and its offsets stay uncommitted. Shared dependencies are
not closed while work may still be using them.

## Running and testing

```sh
go build ./...
go vet ./...
go test ./...
go test -race ./...        # needs cgo and a C compiler
```

- The Iceberg writer tests use iceberg-go's local Hadoop catalog. They are
  skipped on Windows because iceberg-go cannot parse drive-letter paths; run
  them on Linux.
- The object-storage and Polaris classification tests use local fake HTTP
  servers. They need no infrastructure.

Run locally inside the full stack: [deploy/local](../../deploy/local/README.md).
The container image is the `processing-consumer` target of the root
[`Dockerfile`](../../Dockerfile).

## Code layout

| Package | Responsibility |
|---|---|
| `cmd/processing-consumer` | Entry point |
| `internal/config` | Loading, environment overrides, validation |
| `internal/platform/bootstrap` | Dependency construction, rollback, lifecycle, readiness |
| `internal/consumer` | Poll loop, batching, retries, commits, error classes, processors |
| `internal/icebergstore` | Iceberg writer, deduplication, evidence checks, error classification |
| `internal/clickhousestore` | Normalization and HTTP writer |
| `internal/dlq` | Dead-letter publisher |
| `internal/secrets` | Vault KV v2 client |
| `internal/health` | Health HTTP server |
| `internal/testevent` | Test-only helpers for building valid records |
