# Iceberg Raw Event Storage — Low-Level Design

## Scope and ownership

This implementation adds the canonical immutable event-history sink to the existing processing
consumer. Apache Iceberg is the table format, Apache Polaris is the REST catalog, PostgreSQL stores
Polaris catalog metadata, RustFS provides S3-compatible object storage, and Iceberg Go writes Parquet
files. ClickHouse, query APIs, compaction scheduling, and snapshot-expiration scheduling are not part
of this change.

The CloudEvents value and existing Kafka headers remain unchanged; ingestion adds trusted raw-evidence reference headers. The processing consumer validates the same CloudEvents envelope and trusted Kafka headers before storage, verifies the evidence digest/size against the Kafka value, and persists the versioned object reference into optional Iceberg columns. The original
`record.Value` bytes are stored verbatim in `event_json`; normalized columns and trusted provenance
are additional searchable fields, not a replacement for the original evidence.

## Runtime topology

```mermaid
flowchart LR
  K[Kafka observations topic] --> C[Processing consumer]
  C --> V[Existing contract validator]
  V --> W[Iceberg Go writer]
  W --> P[Polaris REST catalog]
  P --> PG[(PostgreSQL catalog metadata)]
  W --> R[(RustFS S3 API)]
  R --> D[Parquet data files and Iceberg metadata]
```

- The consumer owns retries, DLQ routing, and Kafka offset commits.
- The writer owns table initialization, logical-event deduplication, append commits, and Kafka
  source-offset checkpoint metadata in Iceberg snapshot summaries.
- Polaris owns namespace/table metadata and catalog authorization; PostgreSQL is its durable
  metadata backend.
- RustFS stores Iceberg metadata and Parquet data files. Its S3 endpoint is private to the Compose
  network in local deployment.

## Table definition

Catalog/table identifier: `observa.events.raw_events`.

| Field                     | Iceberg type | Required | Meaning                                                 |
| ------------------------- | ------------ | -------: | ------------------------------------------------------- |
| `tenant_id`               | string       |      yes | Trusted ingestion tenant header                         |
| `source_id`               | string       |      yes | Trusted ingestion source header                         |
| `ingestion_id`            | string       |      yes | Trusted ingestion request identifier                    |
| `event_id`                | string       |      yes | CloudEvents `id`                                        |
| `event_source`            | string       |      yes | CloudEvents `source`                                    |
| `event_type`              | string       |      yes | CloudEvents `type`                                      |
| `event_name`              | string       |      yes | Observa `data.event_name`                               |
| `event_time`              | string       |      yes | Original CloudEvents `time` value                       |
| `received_at`             | string       |      yes | Trusted ingestion received-at header                    |
| `kafka_topic`             | string       |      yes | Source topic                                            |
| `kafka_partition`         | int          |      yes | Source partition                                        |
| `kafka_offset`            | long         |      yes | Source offset                                           |
| `kafka_key`               | string       |      yes | Original Kafka key                                      |
| `event_json`              | string       |      yes | Exact original Kafka value bytes decoded as UTF-8 JSON  |
| `dedup_key`               | string       |      yes | SHA-256 logical event identity                          |
| `contract_version`        | string       |      yes | Trusted ingestion contract-version header               |
| `raw_evidence_bucket`     | string       |       no | RustFS bucket containing the byte-for-byte request body |
| `raw_evidence_key`        | string       |       no | Object key for the request body                         |
| `raw_evidence_version_id` | string       |       no | Exact version ID returned by RustFS                     |
| `raw_evidence_sha256`     | string       |       no | SHA-256 of the original HTTP request bytes              |
| `raw_evidence_size`       | long         |       no | Original request body size in bytes                     |

Existing tables are evolved additively with five optional raw-evidence columns through the Iceberg Go schema-update API; existing rows remain null in those columns and legacy Kafka records without evidence headers remain readable. Partially populated or malformed references are rejected. New tables include the same fields at IDs 17–21. The table is created with Parquet and Zstandard compression and partitioned by
`bucket(16, dedup_key)`. The set-based `IN` scan on `dedup_key` is projected through the bucket transform,
allowing Iceberg to prune unrelated partitions. The Iceberg field IDs and partition field ID are
fixed in the writer; future schema evolution must use Iceberg schema evolution APIs and must not
reuse field IDs.

## Logical-event identity

`dedup_key` is the lowercase hexadecimal SHA-256 digest of:

`tenant_id + NUL + source_id + NUL + CloudEvents.source + NUL + CloudEvents.id`

Tenant/source values come only from trusted Kafka headers inserted by ingestion. The producer
payload does not control tenant identity. The event ID alone is not globally unique across tenants
or producer sources, so the complete identity is required.

Before appending, the writer performs one Iceberg `IN` scan for all candidate `dedup_key`
values in the Kafka partition batch. The bucket partition transform allows Iceberg to prune
unrelated partitions; the scan is not repeated once per event. Existing logical identities are
filtered from the candidate Arrow table before the append. This handles producer-side at-least-once
duplicates that arrive at different Kafka offsets. A single active writer is required for this
read-before-append uniqueness check; Iceberg tables do not provide a relational unique constraint.

## Kafka acknowledgement and crash recovery

The existing consumer loop remains the acknowledgement owner. It commits a source record only
after `Processor.Process` returns success. The Iceberg writer follows this sequence:

1. Reload the table metadata from Polaris.
2. Read the current snapshot summary checkpoint for the source topic/partition. If the record offset
   is already at or below the stored high-water mark, return success without writing again.
3. Compute the logical `dedup_key` values for the batch and issue one set-based Iceberg `IN` scan.
   Remove identities already present in the table.
4. Build one Arrow table containing all new rows in the same fetched Kafka partition batch, including
   normalized columns, trusted provenance, exact raw event bytes, and logical dedup keys.
5. Append the Arrow table once. Iceberg Go writes one or more Parquet data files for the batch and
   commits one Iceberg snapshot rather than creating one tiny file/snapshot per event.
6. Include `observa.kafka.checkpoint.<topic>.<partition>=<highest-offset>` in the new snapshot
   summary. Copy all checkpoint properties from the previous current snapshot into the new summary
   before adding the current partition high-water mark.
7. Return success to the consumer; only then does the consumer commit the final Kafka offset in that
   partition batch. Earlier offsets in the batch are covered by that commit.

Crash windows:

- Before Iceberg commit: no new snapshot exists; Kafka replays and the writer appends normally.
- After Iceberg commit but before Kafka commit: replay sees the snapshot high-water mark and skips
  the append, then the consumer commits the source offset.
- After logical duplicate detection but before Kafka commit: replay repeats the set-based deduplication scan,
  recognizes the existing row, and safely commits the offset.
- DLQ publication/commit behaviour remains unchanged from the existing consumer implementation.

This is at-least-once delivery with idempotent sink behaviour, not a distributed transaction between
Kafka and Iceberg. The checkpoint summary is stored in the latest snapshot and carried forward by
every append. Do not remove the current snapshot or strip its custom summary properties. Historical
snapshots can be expired only when the latest snapshot remains intact and retains all checkpoint
properties.

## Concurrency constraint

The consumer groups valid records from each fetched partition into a batch. Invalid records break the
batch: earlier valid records are flushed first, then the invalid record follows the existing retry/
DLQ path, and later valid records are batched separately. After one batch snapshot commits, the
consumer commits only the final offset for that partition batch.

The writer serializes calls with an in-process mutex. The current checkpoint algorithm reads the
latest summary, merges the complete per-partition map, and writes a new snapshot. Two independent
writer processes could race and publish summary maps that omit one another's newly advanced
partition checkpoint. Therefore the Compose deployment uses one processing-consumer replica. Do not
scale this consumer horizontally until a distributed lease/fencing protocol or a separate
transactional checkpoint coordinator is implemented and tested.

## Configuration and secrets

The `iceberg` JSON configuration section is optional. When disabled, the existing validator-only
path and dry-run guard remain unchanged. When enabled, configuration must include:

- Polaris REST URI, catalog name, warehouse/catalog identifier, namespace, and table.
- Polaris client ID and the name of the environment variable containing its client secret.
- RustFS bucket used for the table location; the endpoint returned to Iceberg clients must be reachable from the consumer network. Endpoint, region, and path-style addressing are configured in Polaris storage settings.
- `consumer.dry_run=false`.

The Iceberg Go REST client requests Polaris credential vending with
`X-Iceberg-Access-Delegation: vended-credentials`. Polaris uses its RustFS service identity to call
RustFS STS `AssumeRole`, then returns short-lived scoped S3 credentials, endpoint, region, and
path-style configuration to the Iceberg Go client. The Polaris catalog storage configuration must
include a syntactically valid `roleArn`; RustFS accepts the AWS-compatible `RoleArn` parameter for
its STS flow. Long-lived RustFS service credentials are held by Polaris and the bucket initializer,
not copied into the processing consumer or stored in Iceberg table properties. The local Compose
root identity is a development shortcut; production must use a dedicated RustFS IAM identity with
an explicit bucket/prefix policy and restrict its ability to assume roles.

The local bucket initializer applies COMPLIANCE Object Lock with the configured
`OBSERVA_RUSTFS_RETENTION_DAYS` value (default `1` day for local development only). This default is
not a production retention recommendation. Production retention must be approved by legal/compliance
owners and set to the applicable records-retention requirement. Object Lock requires versioning and
cannot be treated as a substitute for backups, access controls, or storage-account security. The
policy protects new object versions written after it is configured; it does not retroactively lock
objects that predate Object Lock configuration. The local stack creates a fresh bucket, while a
production migration must explicitly assess and protect any existing object versions. The Polaris realm header is set to `POLARIS` and the OAuth
scope is `PRINCIPAL_ROLE:ALL` for the local development principal.

The local Polaris setup script creates the catalog and grants the local root principal catalog
content-management privileges. Polaris 1.8.0 does not create its relational schema at server startup:
the Compose-managed `polaris-schema-init` job idempotently creates/owns the schema even for an
existing PostgreSQL volume, and the version-matched Polaris Admin Tool creates the versioned tables
and initial realm before the server starts. Do not replace this with
handwritten table DDL or an ad-hoc SQL migration. The Admin Tool bootstrap is idempotent for an
already bootstrapped realm. These credentials are strictly local-development defaults. A
production deployment must use a dedicated Polaris principal with least privilege, managed secrets,
TLS, durable PostgreSQL backups, and a hardened RustFS deployment.

## Local deployment

`deploy/local/docker-compose.yml` starts RustFS and its bucket initializer, PostgreSQL, the Polaris Admin Tool bootstrap, Polaris with JDBC persistence, and the catalog setup job before starting the processing consumer. Named volumes preserve RustFS objects and Polaris PostgreSQL metadata across restarts.
The local config file remains dry-run by default; Compose overrides it to enable Iceberg persistence.

## Tests and verification

Unit tests cover processor durability, validation-before-write, batch validation and ordering around
DLQ records, Arrow schema/row construction, sink error propagation, deterministic dedup identity,
checkpoint key construction/parsing, and Iceberg config validation. The complete persistence path requires Docker-backed Kafka, Polaris,
PostgreSQL, and RustFS integration tests; those should be run in the developer environment with the
Go 1.27.3 toolchain and Docker Compose.
