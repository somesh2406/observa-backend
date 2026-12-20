# Data Contracts

Every data shape that crosses a component boundary, in the order an event moves
through the system.

- [1. Event (HTTP request body)](#1-event-http-request-body)
- [2. Raw evidence object](#2-raw-evidence-object)
- [3. Kafka event record](#3-kafka-event-record)
- [4. Dead-letter record](#4-dead-letter-record)
- [5. Iceberg table](#5-iceberg-table)
- [6. ClickHouse table](#6-clickhouse-table)
- [7. Query API responses](#7-query-api-responses)

## 1. Event (HTTP request body)

One CloudEvents 1.0 structured-mode JSON document per request, sent with
`Content-Type: application/cloudevents+json`.

**Source of truth:** [`libs/eventcontract`](../libs/eventcontract/README.md).
It is mirrored by the JSON Schemas in [`schemas/`](../schemas):

| File | `$id` |
|---|---|
| `cloudevent-v1.schema.json` | `…/observa-event-contracts/schemas/cloudevent-v1.schema.json` |
| `event-data-v1.schema.json` | `…/observa-event-contracts/schemas/event-data-v1.schema.json` |
| `producer-event-v1.schema.json` | `…/observa-event-contracts/schemas/producer-event-v1.schema.json` |

The `$id` prefix is `https://somesh2406.github.io`.

### Envelope

| Field | Required | Rule |
|---|---|---|
| `specversion` | yes | `"1.0"` |
| `id` | yes | 1–128 characters; with `source`, identifies the event for deduplication |
| `source` | yes | URI reference, 1–512 characters, no whitespace |
| `type` | yes | `com.observa.user_action`, `com.observa.business_state` or `com.observa.technical_signal` |
| `time` | yes | RFC 3339 timestamp |
| `subject` | no | 1–256 characters |
| `datacontenttype` | yes | `"application/json"` |
| `dataschema` | yes | exactly the `event-data-v1.schema.json` URL |
| `data` | yes | object, below |

### `data`

| Field | Required | Rule |
|---|---|---|
| `event_name` | yes | `^[a-z][a-z0-9]*(?:[._:-][a-z0-9]+)*$`, at most 128 characters |
| `outcome` | no | `succeeded`, `failed`, `denied`, `cancelled`, `unknown` |
| `context.user_id`, `business_application_id`, `session_id`, `request_id` | no | 1–128 characters |
| `context.trace_id` | no | 32 lowercase hex characters, not all zero |
| `context.span_id` | no | 16 lowercase hex characters, not all zero |
| `attributes` | no | object, at most 64 keys, each 1–64 characters |
| `error.code` / `error.category` / `error.message` | no | at least one if `error` is present; 1–128 / 1–64 / ≤512 characters |
| `producer_version` | no | 1–64 characters |

General rules:

- Unknown fields, explicit `null` for optional fields, and more than one JSON
  value are rejected.
- The payload carries **no tenant identity**.
- The processing consumer additionally requires the payload to be valid UTF-8.

Example: [`examples/user-action.cloudevent.json`](../examples/user-action.cloudevent.json).
Valid and invalid cases: [`tests/fixtures/event-contract-cases.json`](../tests/fixtures/event-contract-cases.json).

## 2. Raw evidence object

The ingestion service stores the exact accepted request bytes before
publishing to Kafka.

| Property | Value |
|---|---|
| Bucket | `observa-raw-evidence` (local); versioning and Object Lock `COMPLIANCE` with default retention required |
| Key | `v1/<sha256(tenant_id)>/<sha256(source_id)>/<YYYY>/<MM>/<DD>/<sha256(ingestion_id)>.json` |
| Content type | `application/cloudevents+json` |
| Body | Request body, byte for byte |

The bucket, key, version id, SHA-256 and size travel with the Kafka record
(section 3).

## 3. Kafka event record

| Property | Value |
|---|---|
| Topic | `observa.events.v1` |
| Key | `<tenant_id>:<source_id>` or `<tenant_id>:<source_id>:<session_id>` when `data.context.session_id` is present |
| Value | The event JSON, byte for byte |

Headers (all UTF-8 text):

| Header | Required | Content |
|---|---|---|
| `observa_tenant_id` | yes | Trusted tenant identity |
| `observa_source_id` | yes | Trusted source identity |
| `observa_ingestion_id` | yes | 32-hex-character id generated per accepted request |
| `observa_received_at` | yes | Server receive time, RFC 3339 with nanoseconds, UTC |
| `observa_contract_version` | yes | `1` |
| `observa_evidence_bucket` | together | Evidence object bucket |
| `observa_evidence_key` | together | Evidence object key |
| `observa_evidence_version_id` | together | Immutable object version |
| `observa_evidence_sha256` | together | Lowercase hex SHA-256 of the value |
| `observa_evidence_size` | together | Value size in bytes |

The five evidence headers are either all present or all absent. Each
`observa_*` header may appear only once. The consumer rejects a record whose
key does not match the headers, or whose value does not match the evidence
hash and size.

Topic settings are declared in
[`deploy/local/kafka/topics.yaml`](../deploy/local/kafka/topics.yaml).
`max.message.bytes` is 2 MiB, above the 1 MiB HTTP body limit.

## 4. Dead-letter record

Topic `observa.events.dlq.v1`. The consumer publishes a record here only for a
permanent, record-specific failure, and commits the source offset only after
the broker acknowledges the publication.

- Key, value, timestamp and every original header are copied unchanged.
- Added headers:

| Header | Content |
|---|---|
| `observa_dlq_original_topic` | Source topic |
| `observa_dlq_original_partition` | Source partition |
| `observa_dlq_original_offset` | Source offset |
| `observa_dlq_failed_at` | Failure time, RFC 3339 UTC |
| `observa_dlq_attempts` | Processing attempts made |
| `observa_dlq_error_type` | `permanent` |
| `observa_dlq_error` | Error message, truncated to 4096 bytes |

## 5. Iceberg table

`observa.events` in the Polaris catalog `observa_local` (local). Location
`s3://observa-warehouse/observa/events`. Format version 2, Parquet with zstd,
partitioned by `bucket(16, dedup_key)`. The processing consumer creates it if
missing.

| # | Column | Type | Source |
|---|---|---|---|
| 1 | `tenant_id` | string | header |
| 2 | `source_id` | string | header |
| 3 | `ingestion_id` | string | header |
| 4 | `event_id` | string | `id` |
| 5 | `event_source` | string | `source` |
| 6 | `event_type` | string | `type` |
| 7 | `event_name` | string | `data.event_name` |
| 8 | `event_time` | string | `time`, as sent |
| 9 | `received_at` | string | header |
| 10 | `kafka_topic` | string | record |
| 11 | `kafka_partition` | int | record |
| 12 | `kafka_offset` | long | record |
| 13 | `kafka_key` | string | record |
| 14 | `event_json` | string | record value, byte for byte |
| 15 | `dedup_key` | string | `sha256(tenant ‖ source ‖ event source ‖ event id)` |
| 16 | `contract_version` | string | header |
| 17–21 | `raw_evidence_bucket`, `_key`, `_version_id`, `_sha256`, `_size` | string ×4, long (optional) | evidence headers |

Columns 1–16 are required. Each snapshot's summary records
`observa.kafka.checkpoint.<topic>.<partition>` as information only; the writer
never uses it to skip records.

## 6. ClickHouse table

`observa.normalized_events`, defined by the non-destructive script
[`deploy/local/clickhouse/001-normalized-events.sql`](../deploy/local/clickhouse/001-normalized-events.sql).

| Setting | Value |
|---|---|
| Engine | `ReplacingMergeTree(version)` |
| Partition | `cityHash64(tenant_id) % 16` |
| Order (deduplication key) | `(tenant_id, dedup_key)` |
| `version` | `received_at` in Unix nanoseconds; the latest copy wins after merges |
| Skip indexes | Bloom filters on `user_id`, `session_id` |

Columns beyond the Iceberg set:

- `event_subject`, `outcome`, `user_id`, `business_application_id`,
  `session_id`, `request_id`, `trace_id`, `span_id` (empty string when absent)
- `event_time` and `received_at` as `DateTime64(9, 'UTC')`

`DateTime64(9)` only holds 1900-01-01 to 2262-04-11 23:47:16 UTC. The consumer
rejects events outside that range before writing either sink.

Duplicates are visible until ClickHouse merges parts. Queries that must see
each event once should use `FINAL` or aggregate by `dedup_key`.

Readers: the query service connects as `observa_query`
([`users.d/observa-query.xml`](../deploy/local/clickhouse/users.d/observa-query.xml)),
which has `SELECT` on this table only and a `readonly=2` profile.

## 7. Query API responses

Served by the [query service](../services/observa-query-service/README.md)
under `/api/v1/`, as `application/json` with `Cache-Control: no-store`. The
service README is the full reference for endpoints, parameters, fields and
their mapping to the columns above. The shapes below are what every client
depends on.

| Shape | Members |
|---|---|
| Listing | `data` (array, never `null`); `pagination` `{next_cursor, has_more, limit}`; `window` `{from, to}` only on tenant-wide `/actors` and `/sessions` |
| Actor detail | `actor`, `activity_summary`, `session_summary`, `most_recent_activity`, `most_recent_session` |
| Session detail | `session`, `time_boundaries`, `activity_summary` |
| Dashboard overview | `window`, `summary`, `activity_trend` (one entry per UTC day, never `null`), `category_breakdown`, `outcome_breakdown` |
| Error | `{"error": {"code", "message", "request_id"}}` |

Rules:

- Timestamps are RFC 3339 in UTC with up to nanosecond precision. Time
  windows are half-open, `[from, to)`.
- Nullable fields are always present, as `null`. Arrays are never `null`.
- `next_cursor` is opaque. It is valid only with the same tenant, endpoint and
  filters; only `limit` may change between pages.
- Activity `category` is `event_type` without the `com.observa.` prefix, and
  `application_id` is the event's `business_application_id`.
- `attributes` is returned exactly as the producer sent it.
