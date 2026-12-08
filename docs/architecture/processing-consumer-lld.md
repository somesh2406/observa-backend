# Processing Consumer Service — Low-Level Design

## Scope

The processing consumer is an independently deployable service that reads accepted CloudEvents
from Kafka, validates the ingestion boundary, persists the original event to Apache Iceberg when
enabled, invokes the configured processor, and owns the source-record acknowledgement decision.

## Module and package layout

- `cmd/processing-consumer` — minimal CLI entry point and application invocation.
- `internal/platform/bootstrap/build.go` — configuration loading and dependency composition.
- `internal/platform/bootstrap/application.go` — service lifecycle, signal handling, graceful
  shutdown, and resource cleanup.
- `internal/platform/logger` — structured JSON/text logging.
- `internal/config` — strict JSON decoding, duration parsing, environment overrides and validation.
- `internal/consumer` — franz-go consumer-group client, poll loop, processor interface, retry policy,
  DLQ handoff and guarded offset commits.
- `internal/dlq` — Kafka DLQ publisher that preserves the original record and adds failure metadata.
- `internal/icebergstore` — Apache Iceberg Go REST-catalog client, Parquet append writer, logical-event deduplication, and Kafka checkpoint metadata.
- `internal/health` — liveness and broker-readiness endpoints.
- `libs/eventcontract` — shared CloudEvents v1 decoder/validator.

The processing consumer does not import ingestion's `internal` packages. Its bootstrap layout
mirrors the separation of concerns established in the ingestion service without coupling their
runtime implementations.

## Consumer group design

| Setting           | Local default               | Purpose                                                                                  |
| ----------------- | --------------------------- | ---------------------------------------------------------------------------------------- |
| Group ID          | `observa-processing-v1`     | Consumer group identity; current Iceberg checkpoint protocol requires one active replica |
| Input topic       | `observa.events.v1`         | Accepted ingestion stream                                                                |
| DLQ topic         | `observa.events.dlq.v1`     | Failed-record stream                                                                     |
| Client ID         | `observa-processing-local`  | Broker-side client diagnostics                                                           |
| Balancer          | Cooperative sticky          | Reduce disruptive partition movement                                                     |
| Auto commit       | Disabled                    | Application controls acknowledgement boundary                                            |
| Rebalance barrier | Block while handling a poll | Avoid surrendering ownership mid-batch                                                   |
| Reset position    | earliest                    | New local group reads retained records                                                   |

Kafka creates consumer-group metadata automatically when a consumer joins with a group ID. Do not
add consumer groups to topic provisioning. Topic provisioning remains responsible for input and
DLQ topics. Replicas of the same logical processor share one group ID; independent processing
responsibilities use separate group IDs.

The local broker has one input partition. The production catalogue has twelve input partitions,
but the current Iceberg checkpoint-summary merge is single-writer: deploy one processing-consumer
replica only. Kafka partitioning does not override this storage-writer constraint.

## Application composition

`main.go` resolves the configuration path and calls `bootstrap.Build`. `Build` validates the
configuration, creates the logger, resolves the Kafka password from its named environment
variable, constructs the DLQ producer, constructs the consumer runner with the selected processor,
and creates the health server. When Iceberg is enabled, it also initializes the Polaris catalog and
creates/loads the Iceberg table before the consumer starts. `Application.Run` starts the health server
and consumer concurrently, cancels the consumer on shutdown or component failure, waits within the
configured shutdown deadline, and closes the Kafka clients and Iceberg catalog client.

This keeps `main.go` free of infrastructure wiring and makes construction/lifecycle independently
testable.

## Record processing and acknowledgement

`Processor.Process(ctx, record)` must return nil only when its work is complete. `Processor.Durable()`
is a safety declaration; it is not runtime proof of persistence. A durable implementation may also
implement `RecordValidator` and `BatchProcessor`; the runner validates records, groups valid records
per fetched partition, and commits the batch's final offset only after batch durability is confirmed.

The `ContractValidator` remains unchanged and:

- Decodes and validates the CloudEvent through `libs/eventcontract`.
- Requires tenant, source, ingestion ID, received-at and contract-version Kafka headers.
- Rejects duplicate metadata headers.
- Validates the received-at timestamp and supported contract version.
- Verifies that the Kafka key matches tenant/source/session metadata.
- Reports `Durable() == false`.

When `iceberg.enabled=true`, `IcebergProcessor` invokes that validator and then appends the original
Kafka value bytes and trusted provenance to `events.raw_events`. The runner batches valid records
from one fetched partition, flushes before an invalid record, and commits only the final offset after
the Iceberg batch snapshot succeeds. It reports `Durable() == true` only because its `Process` and
`ProcessBatch` methods wait for the Iceberg commit (or prove the logical events already exist). When
Iceberg is disabled, the existing validator-only dry-run path remains.

When a durable processor is wired and dry-run is disabled:

1. A successful processor call is followed by a manual source offset commit.
2. `PermanentError` is not retried; it is sent to the DLQ.
3. Unclassified errors are treated as transient and retried with bounded exponential backoff.
4. Exhausted transient failures are sent to the DLQ.
5. The DLQ publisher waits for Kafka acknowledgement.
6. The source offset is committed only after successful DLQ publication.
7. If DLQ publication fails, the source offset remains uncommitted and the consumer stops.

The DLQ record preserves source key, value and headers and appends original topic, partition,
offset, failure timestamp, attempt count, error type and error text as `observa_dlq_*` headers.

This is at-least-once DLQ handoff, not an atomic transaction. A crash after DLQ acknowledgement but
before source-offset commit can publish the same source record to the DLQ again. DLQ consumers
must deduplicate using original topic/partition/offset. A failed DLQ publish never advances the
source offset.

`max_attempts` includes the initial attempt. Permanent failures use one attempt. Transient retries
use exponential backoff with bounded 50–100% jitter, capped at `retry_max_backoff`. Retry counts are in-process; a process crash
can cause a replayed source record to begin a new retry sequence.

## Rebalance and shutdown lifecycle

The runner uses group-managed assignment and cooperative sticky balancing. It blocks rebalances
while a fetched poll is handled and releases the barrier after the poll, including failure paths.
Partitions are processed sequentially. Within a partition, valid records are batched; an invalid
record flushes the preceding valid batch before it is sent through the existing retry/DLQ path.
Successful batches commit only their final offset after durable persistence. The runner exits on an
unrecoverable processing, DLQ or commit failure so the supervisor can restart it and Kafka can
redeliver the unacknowledged source record.

The application handles SIGINT/SIGTERM, cancels the poll loop, shuts down the health server with a
configured deadline, waits for the consumer loop, and closes the consumer and DLQ producer clients.

## Health

- `GET /health/live`: process is alive; independent of Kafka.
- `GET /health/ready`: performs a bounded Kafka broker ping and returns 503 on failure.

Readiness currently proves broker connectivity, not partition assignment or active processing.

## Security

Kafka supports optional TLS (minimum TLS 1.2) and SASL PLAIN, SCRAM-SHA-256, or SCRAM-SHA-512.
PLAIN requires TLS. Both consumer and DLQ producer use the same broker security configuration.
When SASL is enabled, the username and password are fetched from Vault KV v2 at startup. The KV v2
path is relative to the `secret` mount, and the token is read from `vault.token_env`. Vault errors
are fatal and there is no fallback to checked-in credentials. The Vault client is implemented in
the processing-consumer module rather than importing ingestion's internal package. TLS verification
is enabled by default; `skip_tls_verify` is rejected outside development.

## Deferred

- Prometheus/OpenTelemetry metrics, traces and partition-lag reporting.
- DLQ replay tooling, redrive authorization and operator workflow.
- Durable retry scheduling across process restarts.
- Distributed writer fencing and horizontal consumer scaling.
- Snapshot expiration/compaction automation and storage lifecycle policy.
- End-to-end crash/rebalance/storage-failure tests against real Kafka, Polaris and RustFS; representative throughput/load tests.

## Ingestion raw-evidence reference

Kafka records produced by the updated ingestion service include a complete raw-evidence reference
(bucket, key, object version ID, SHA-256, and byte size). The Iceberg writer validates that the
SHA-256 and size match the exact Kafka value and persists the reference in optional columns on
`observa.events.raw_events`. Existing tables are evolved additively; older records without the
headers remain readable and have null evidence-reference columns. Partial or invalid references
fail processing and follow the existing retry/DLQ policy.

## ClickHouse dual-sink projection

When `clickhouse.enabled=true`, ClickHouse is enabled alongside Iceberg; ClickHouse-only
processing is deliberately rejected. The processing consumer constructs a `DualSinkProcessor`
that validates each record and writes each same-partition batch to Iceberg first, then to
ClickHouse. The Kafka source offset is committed only after both writers return success. The
existing Iceberg-only mode remains unchanged when ClickHouse is disabled.

The ClickHouse target is `observa.normalized_events`. It stores normalized tenant/source/event
dimensions (including user, session, request, trace, business-application and outcome context),
event and receipt timestamps (`DateTime64(9, 'UTC')`), Kafka provenance, the original CloudEvent
JSON, the shared logical `dedup_key`, and optional raw-evidence object metadata. Tenant/time
ordering supports analytical time windows; bloom-filter skip indexes support user/session filters.
`ReplacingMergeTree(version)` is partitioned by receipt month and ordered by tenant, event time,
session, and logical dedup key; user/session bloom-filter skip indexes support common journey
filters. Low-cardinality types are used for common dimensions; the original event JSON remains
available for forensic reconstruction. Exact replay rows share their ClickHouse sorting key, while
the grouped `argMax` query below provides logical deduplication across partitions and versions.

### Partial failures and replay

This is an at-least-once dual write, not a distributed transaction:

- Iceberg is written first. If Iceberg fails, ClickHouse is not attempted and the Kafka offset is
  not committed.
- If Iceberg succeeds but ClickHouse fails, the batch fails and the Kafka offset is not committed.
  On replay, Iceberg's existing snapshot checkpoint makes the already committed offsets a no-op;
  ClickHouse is attempted again.
- If ClickHouse accepted an insert but the HTTP response was lost, the same Kafka-origin batch
  produces the same `insert_deduplication_token` on retry. ClickHouse's bounded non-replicated
  insert-deduplication window suppresses an identical batch retry. The stable `dedup_key` and
  `ReplacingMergeTree` provide logical deduplication after that window.
- If a batch is split into per-record fallback after repeated batch failures, ClickHouse may
  physically contain multiple versions of a logical event. Query consumers must use a grouped
  `argMax(..., version)` projection by `(tenant_id, dedup_key)` rather than assuming background
  merges have completed.

There is no atomic commit across Polaris/Iceberg and ClickHouse. After bounded retries, the existing
consumer sends the failed source record to the DLQ and advances the source offset only after the DLQ
broker acknowledgement. A DLQ publication failure leaves the source offset uncommitted and stops
the consumer. A record in the DLQ is durably handed off, but is not guaranteed to be queryable in
both analytical sinks until an authorized redrive succeeds. The dual-sink processor itself returns
success only after both sinks have persisted the event. The current Iceberg checkpoint-summary
protocol still requires one processing-consumer replica.

### ClickHouse local deployment and configuration

Compose provisions ClickHouse 25.8 with a persistent `observa_clickhouse_data` volume, HTTP on
`127.0.0.1:8123`, and authenticated health checks. A one-shot `clickhouse-init` job applies the
idempotent SQL migration at `deploy/local/clickhouse/init/001-normalized-events.sql` on Compose
startup. By default, the Go writer uses a least-privilege runtime account and verifies the
pre-provisioned table rather than requiring DDL privileges. `clickhouse.auto_create=true` is an
explicit development/bootstrap option that lets the writer create the database and table. The
Iceberg catalog/table and ClickHouse table are included in readiness checks alongside Kafka.

Set `OBSERVA_CLICKHOUSE_PASSWORD` to a non-default secret before use. The consumer receives the
secret through `OBSERVA_PROCESSING_CLICKHOUSE_PASSWORD`; JSON contains only the name of that
environment variable. Relevant settings:

- `OBSERVA_PROCESSING_CLICKHOUSE_ENABLED`
- `OBSERVA_PROCESSING_CLICKHOUSE_AUTO_CREATE` (explicit schema bootstrap; normally false)
- `OBSERVA_PROCESSING_CLICKHOUSE_ENDPOINT`
- `OBSERVA_PROCESSING_CLICKHOUSE_DATABASE`
- `OBSERVA_PROCESSING_CLICKHOUSE_TABLE`
- `OBSERVA_PROCESSING_CLICKHOUSE_USERNAME`
- `OBSERVA_PROCESSING_CLICKHOUSE_PASSWORD_ENV`
- `OBSERVA_PROCESSING_CLICKHOUSE_REQUEST_TIMEOUT`
- `OBSERVA_PROCESSING_CLICKHOUSE_MAX_BATCH_ROWS`

### Query and verification

The ingestion `202 Accepted` confirms Kafka publication, not completion of downstream dual-sink processing; query with a bounded retry/poll until the consumer has processed the record. After that, verify the same event in both sinks using its
CloudEvents ID and trusted tenant identity.

Iceberg (through your configured Iceberg SQL engine):

```sql
SELECT tenant_id, event_id, event_name, kafka_topic, kafka_partition, kafka_offset
FROM observa.events.raw_events
WHERE tenant_id = 'TENANT_ID' AND event_id = 'EVENT_ID';
```

ClickHouse (HTTP interface or `clickhouse-client`):

```sql
SELECT tenant_id, event_id, event_name, event_time, received_at,
       kafka_topic, kafka_partition, kafka_offset, raw_evidence_sha256
FROM observa.normalized_events
WHERE tenant_id = 'TENANT_ID' AND event_id = 'EVENT_ID'
ORDER BY version DESC
LIMIT 1;
```

For a deduplicated analytical projection across monthly partitions and all physical versions:

```sql
SELECT tenant_id, dedup_key,
       argMax(event_id, version) AS event_id,
       argMax(event_name, version) AS event_name,
       argMax(event_time, version) AS event_time,
       argMax(event_json, version) AS event_json
FROM observa.normalized_events
WHERE tenant_id = 'TENANT_ID'
GROUP BY tenant_id, dedup_key;
```

Run tests with:

```sh
go test ./services/processing-consumer/internal/clickhousestore ./services/processing-consumer/internal/consumer ./services/processing-consumer/internal/config
go test ./services/processing-consumer/...
```

If the ClickHouse schema changes, update the next numbered SQL migration and run the migration job
again with `docker compose -f deploy/local/docker-compose.yml run --rm clickhouse-init`.

If the ClickHouse schema changes, add a numbered SQL migration and run
`docker compose -f deploy/local/docker-compose.yml run --rm clickhouse-init` to apply it.

The `clickhousestore` unit tests use an HTTP test server. An opt-in real ClickHouse integration test
is available:

```sh
OBSERVA_CLICKHOUSE_INTEGRATION_ENDPOINT=http://127.0.0.1:8123 \
OBSERVA_CLICKHOUSE_INTEGRATION_USERNAME=observa \
OBSERVA_CLICKHOUSE_INTEGRATION_PASSWORD="$OBSERVA_CLICKHOUSE_PASSWORD" \
go test ./services/processing-consumer/internal/clickhousestore -run TestClickHouseIntegrationWriteAndQuery -count=1 -v
```

Full dual-store verification additionally requires Kafka topics and Polaris/RustFS; after
`docker compose up -d --build`, submit a valid event through the gateway and query both stores as
above.
