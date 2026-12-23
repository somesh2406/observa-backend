-- ClickHouse normalized analytical projection.
--
-- Non-destructive and safe to run on every local startup: it creates the
-- database and table only when they are missing and never drops or alters
-- existing data. Schema changes to an existing table need an explicit migration.

CREATE DATABASE IF NOT EXISTS observa;

CREATE TABLE IF NOT EXISTS observa.normalized_events
(
    tenant_id String,
    source_id String,
    ingestion_id String,
    event_id String,
    event_source String,
    event_type LowCardinality(String),
    event_name LowCardinality(String),
    event_subject String,
    outcome LowCardinality(String),
    user_id String,
    business_application_id String,
    session_id String,
    request_id String,
    trace_id String,
    span_id String,
    event_time DateTime64(9, 'UTC'),
    received_at DateTime64(9, 'UTC'),
    kafka_topic LowCardinality(String),
    kafka_partition Int32,
    kafka_offset Int64,
    kafka_key String,
    event_json String,
    dedup_key FixedString(64),
    contract_version LowCardinality(String),
    raw_evidence_bucket Nullable(String),
    raw_evidence_key Nullable(String),
    raw_evidence_version_id Nullable(String),
    raw_evidence_sha256 Nullable(String),
    raw_evidence_size Nullable(Int64),
    version UInt64,

    INDEX idx_user_id user_id TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_session_id session_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY cityHash64(tenant_id) % 16
ORDER BY (tenant_id, dedup_key)
SETTINGS non_replicated_deduplication_window = 10000;
