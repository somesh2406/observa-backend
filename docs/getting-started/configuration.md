# Configuration

The ingestion service loads a JSON file through Viper. The path comes from `--config`, then
`OBSERVA_CONFIG_FILE`; if neither is set, it searches for `configs/ingestion.local.json`.
Environment variables use the `OBSERVA_` prefix and replace dots with underscores
(`services/ingestion/cmd/ingestion/main.go:11-18`;
`services/ingestion/internal/config/config.go:77-109`).

The defaults below are set in `setDefaults`; where no default is set, the value must come from
the configuration file or environment and may be required by validation or startup
(`services/ingestion/internal/config/config.go:112-138`).

## Fields

| `mapstructure` field                   | Go type         | Default                                    | Environment variable                           | Validation / behavior                                                                                                               |
| -------------------------------------- | --------------- | ------------------------------------------ | ---------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `service`                              | `string`        | `Observa Ingestion Service`                | `OBSERVA_SERVICE`                              | No additional validation.                                                                                                           |
| `environment`                          | `string`        | none                                       | `OBSERVA_ENVIRONMENT`                          | Required and nonblank.                                                                                                              |
| `http.address`                         | `string`        | `127.0.0.1:8080`                           | `OBSERVA_HTTP_ADDRESS`                         | In unauthenticated local mode, must parse as host:port and host must be literal `127.0.0.1` or `::1`.                               |
| `http.read_header_timeout`             | `time.Duration` | `5s`                                       | `OBSERVA_HTTP_READ_HEADER_TIMEOUT`             | Must be positive.                                                                                                                   |
| `http.read_timeout`                    | `time.Duration` | `15s`                                      | `OBSERVA_HTTP_READ_TIMEOUT`                    | Must be positive.                                                                                                                   |
| `http.write_timeout`                   | `time.Duration` | `15s`                                      | `OBSERVA_HTTP_WRITE_TIMEOUT`                   | Must be positive.                                                                                                                   |
| `http.idle_timeout`                    | `time.Duration` | `60s`                                      | `OBSERVA_HTTP_IDLE_TIMEOUT`                    | Must be positive.                                                                                                                   |
| `http.shutdown_timeout`                | `time.Duration` | `15s`                                      | `OBSERVA_HTTP_SHUTDOWN_TIMEOUT`                | Must be positive.                                                                                                                   |
| `http.max_body_bytes`                  | `int64`         | `1048576`                                  | `OBSERVA_HTTP_MAX_BODY_BYTES`                  | Range 1 byte through 16 MiB.                                                                                                        |
| `http.publish_timeout`                 | `time.Duration` | `5s`                                       | `OBSERVA_HTTP_PUBLISH_TIMEOUT`                 | Must be positive.                                                                                                                   |
| `development.allow_unauthenticated`    | `bool`          | `false` (zero value)                       | `OBSERVA_DEVELOPMENT_ALLOW_UNAUTHENTICATED`    | If true, `environment` must equal `development`, tenant/source IDs must be nonblank, and bind address must use literal loopback IP. |
| `development.tenant_id`                | `string`        | empty                                      | `OBSERVA_DEVELOPMENT_TENANT_ID`                | Required when unauthenticated mode is enabled.                                                                                      |
| `development.source_id`                | `string`        | empty                                      | `OBSERVA_DEVELOPMENT_SOURCE_ID`                | Required when unauthenticated mode is enabled.                                                                                      |
| `kafka.brokers`                        | `[]string`      | empty                                      | `OBSERVA_KAFKA_BROKERS`                        | At least one host:port address; no blank entries.                                                                                   |
| `kafka.topic`                          | `string`        | empty                                      | `OBSERVA_KAFKA_TOPIC`                          | Required and nonblank.                                                                                                              |
| `kafka.delivery_timeout`               | `time.Duration` | `5s`                                       | `OBSERVA_KAFKA_DELIVERY_TIMEOUT`               | Must be positive.                                                                                                                   |
| `kafka.sasl_mechanism`                 | `string`        | empty                                      | `OBSERVA_KAFKA_SASL_MECHANISM`                 | Empty, `PLAIN`, `SCRAM-SHA-256`, or `SCRAM-SHA-512`; any configured SASL requires Vault enabled. `PLAIN` requires TLS.              |
| `kafka.tls`                            | `bool`          | `false` (zero value)                       | `OBSERVA_KAFKA_TLS`                            | `PLAIN` requires true.                                                                                                              |
| `kafka.username_secret_key`            | `string`        | `kafka_username`                           | `OBSERVA_KAFKA_USERNAME_SECRET_KEY`            | Nonblank when Vault is enabled.                                                                                                     |
| `kafka.password_secret_key`            | `string`        | `kafka_password`                           | `OBSERVA_KAFKA_PASSWORD_SECRET_KEY`            | Nonblank when Vault is enabled.                                                                                                     |
| `vault.enabled`                        | `bool`          | `false` (zero value)                       | `OBSERVA_VAULT_ENABLED`                        | Enables Vault credential retrieval.                                                                                                 |
| `vault.address`                        | `string`        | empty                                      | `OBSERVA_VAULT_ADDRESS`                        | Required and nonblank when Vault is enabled.                                                                                        |
| `vault.kv_v2_path`                     | `string`        | empty                                      | `OBSERVA_VAULT_KV_V2_PATH`                     | Required when enabled; must be relative to the KV v2 mount and must not start `secret/` or contain `/data/`.                        |
| `vault.token_env`                      | `string`        | `VAULT_TOKEN`                              | `OBSERVA_VAULT_TOKEN_ENV`                      | Names the environment variable holding the Vault token.                                                                             |
| `vault.request_timeout`                | `time.Duration` | `3s`                                       | `OBSERVA_VAULT_REQUEST_TIMEOUT`                | Must be positive.                                                                                                                   |
| `vault.skip_tls_verify`                | `bool`          | `false` (zero value)                       | `OBSERVA_VAULT_SKIP_TLS_VERIFY`                | Permitted only when `environment=development`.                                                                                      |
| `tenant_rate_limit.requests`           | `int`           | `100`                                      | `OBSERVA_TENANT_RATE_LIMIT_REQUESTS`           | Must be positive.                                                                                                                   |
| `tenant_rate_limit.window`             | `time.Duration` | `1m`                                       | `OBSERVA_TENANT_RATE_LIMIT_WINDOW`             | Must be positive and at least 1 ms.                                                                                                 |
| `tenant_rate_limit.redis_address`      | `string`        | `127.0.0.1:6380`                           | `OBSERVA_TENANT_RATE_LIMIT_REDIS_ADDRESS`      | Required and nonblank.                                                                                                              |
| `tenant_rate_limit.redis_username_env` | `string`        | `OBSERVA_TENANT_RATE_LIMIT_REDIS_USERNAME` | `OBSERVA_TENANT_RATE_LIMIT_REDIS_USERNAME_ENV` | Names the environment variable containing Redis username.                                                                           |
| `tenant_rate_limit.redis_password_env` | `string`        | `OBSERVA_TENANT_RATE_LIMIT_REDIS_PASSWORD` | `OBSERVA_TENANT_RATE_LIMIT_REDIS_PASSWORD_ENV` | Names the environment variable containing Redis password.                                                                           |
| `tenant_rate_limit.redis_db`           | `int`           | `0`                                        | `OBSERVA_TENANT_RATE_LIMIT_REDIS_DB`           | Must not be negative.                                                                                                               |
| `tenant_rate_limit.redis_tls`          | `bool`          | `false` (zero value)                       | `OBSERVA_TENANT_RATE_LIMIT_REDIS_TLS`          | Enables TLS with minimum TLS 1.2.                                                                                                   |
| `tenant_rate_limit.dial_timeout`       | `time.Duration` | `2s`                                       | `OBSERVA_TENANT_RATE_LIMIT_DIAL_TIMEOUT`       | Must be positive.                                                                                                                   |
| `evidence_storage.enabled`             | `bool`          | `false` (zero value)                       | `OBSERVA_EVIDENCE_STORAGE_ENABLED`             | Must be enabled for the ingestion service to start; ingestion fails closed without durable raw evidence.                            |
| `evidence_storage.endpoint`            | `string`        | `http://127.0.0.1:9000`                    | `OBSERVA_EVIDENCE_STORAGE_ENDPOINT`            | Absolute HTTP(S) S3-compatible endpoint; Compose uses `http://rustfs:9000` on the private Docker network. Use HTTPS in production.  |
| `evidence_storage.region`              | `string`        | `us-east-1`                                | `OBSERVA_EVIDENCE_STORAGE_REGION`              | SigV4 signing region.                                                                                                               |
| `evidence_storage.bucket`              | `string`        | `observa-raw-evidence`                     | `OBSERVA_EVIDENCE_STORAGE_BUCKET`              | Existing bucket; initializer creates it with versioning and Object Lock.                                                            |
| `evidence_storage.access_key_env`      | `string`        | `OBSERVA_RUSTFS_ACCESS_KEY`                | `OBSERVA_EVIDENCE_STORAGE_ACCESS_KEY_ENV`      | Name of environment variable containing the S3 access key.                                                                          |
| `evidence_storage.secret_key_env`      | `string`        | `OBSERVA_RUSTFS_SECRET_KEY`                | `OBSERVA_EVIDENCE_STORAGE_SECRET_KEY_ENV`      | Name of environment variable containing the S3 secret key.                                                                          |
| `evidence_storage.request_timeout`     | `time.Duration` | `5s`                                       | `OBSERVA_EVIDENCE_STORAGE_REQUEST_TIMEOUT`     | Positive HTTP timeout for S3 requests.                                                                                              |
| `logger.level`                         | `string`        | `info`                                     | `OBSERVA_LOGGER_LEVEL`                         | Case-insensitive `debug`, `info`, `warn`, or `error`.                                                                               |
| `logger.format`                        | `string`        | `json`                                     | `OBSERVA_LOGGER_FORMAT`                        | Case-insensitive `json` or `text`.                                                                                                  |
| `logger.add_source`                    | `bool`          | `false` (zero value)                       | `OBSERVA_LOGGER_ADD_SOURCE`                    | No additional validation.                                                                                                           |

The Go struct definitions and mapstructure tags are in
`services/ingestion/internal/config/config.go:13-75`. Default values and validation are in
`services/ingestion/internal/config/config.go` (defaults and validation).

## Runtime-specific environment

The Compose file sets `OBSERVA_CONFIG_FILE`, `OBSERVA_ENVIRONMENT=production`,
`OBSERVA_HTTP_ADDRESS=0.0.0.0:8080`, `OBSERVA_DEVELOPMENT_ALLOW_UNAUTHENTICATED=false`,
and Kafka/tenant Redis connection overrides
(`deploy/local/docker-compose.yml:146-179`). The local JSON file's development mode is therefore
overridden in the integrated Compose stack.

The edge gateway uses separate variables that are read by Compose or Envoy templates rather
than by the ingestion `Config` struct: `OBSERVA_JWT_ISSUER`, `OBSERVA_JWT_AUDIENCE`,
`OBSERVA_JWKS_URL`, `OBSERVA_JWKS_HOST`, `OBSERVA_JWKS_PORT`,
`OBSERVA_EDGE_RATE_LIMIT_REQUESTS`, `OBSERVA_EDGE_RATE_LIMIT_UNIT`,
`OBSERVA_GATEWAY_HOST`, `OBSERVA_GATEWAY_TLS_CERT_FILE`, and
`OBSERVA_GATEWAY_TLS_KEY_FILE`. See `.env.example` and `deploy/local/docker-compose.yml`.

## Compose-specific Redis address

The `OBSERVA_TENANT_RATE_LIMIT_REDIS_ADDRESS` value in `.env.example` is the host-side address
used when running the Go service directly on the host (`127.0.0.1:6380`). The integrated Compose
stack must use Docker service DNS instead. It reads
`OBSERVA_COMPOSE_TENANT_RATE_LIMIT_REDIS_ADDRESS`, which defaults to `redis-tenant:6379`.
Do not set the host-loopback address as the Compose container's Redis endpoint.

## Processing consumer configuration

The independent processing-consumer reads `configs/processing.local.json` (or the path passed
with `--config`). Unlike ingestion, it uses a strict standard-library JSON decoder and rejects
unknown fields. Duration values are JSON strings parsed with `time.ParseDuration`. Environment
overrides use the `OBSERVA_PROCESSING_` prefix, except the shared `OBSERVA_ENVIRONMENT`.

| JSON field                           | Local value                | Environment override                      | Behavior                                                                                             |
| ------------------------------------ | -------------------------- | ----------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `http.address`                       | `127.0.0.1:8081`           | `OBSERVA_PROCESSING_HTTP_ADDRESS`         | Health listener; Compose binds `0.0.0.0:8081` internally.                                            |
| `http.read_header_timeout`           | `5s`                       | —                                         | Must be positive.                                                                                    |
| `http.shutdown_timeout`              | `15s`                      | —                                         | Graceful HTTP shutdown deadline.                                                                     |
| `kafka.brokers`                      | `127.0.0.1:9092`           | `OBSERVA_PROCESSING_KAFKA_BROKERS`        | Comma-separated host:port list.                                                                      |
| `kafka.sasl_mechanism`               | empty                      | `OBSERVA_PROCESSING_KAFKA_SASL_MECHANISM` | Empty, `PLAIN`, `SCRAM-SHA-256`, or `SCRAM-SHA-512`. PLAIN requires TLS.                             |
| `kafka.username`                     | empty                      | `OBSERVA_PROCESSING_KAFKA_USERNAME`       | SASL username.                                                                                       |
| `kafka.password_env`                 | empty                      | `OBSERVA_PROCESSING_KAFKA_PASSWORD_ENV`   | Name of the environment variable containing the password; never put the password in JSON.            |
| `kafka.tls`                          | `false`                    | `OBSERVA_PROCESSING_KAFKA_TLS`            | Enables TLS 1.2 or newer.                                                                            |
| `consumer.group_id`                  | `observa-processing-v1`    | `OBSERVA_PROCESSING_KAFKA_GROUP_ID`       | Consumer group identity.                                                                             |
| `consumer.topics`                    | `observa.events.v1`        | `OBSERVA_PROCESSING_KAFKA_TOPICS`         | Comma-separated subscription list.                                                                   |
| `consumer.client_id`                 | `observa-processing-local` | `OBSERVA_PROCESSING_KAFKA_CLIENT_ID`      | Broker-side client identity.                                                                         |
| `consumer.min_fetch_bytes`           | `1`                        | —                                         | Minimum fetch response bytes.                                                                        |
| `consumer.max_fetch_bytes`           | `52428800`                 | —                                         | Maximum aggregate fetch response bytes (50 MiB).                                                     |
| `consumer.max_fetch_partition_bytes` | `10485760`                 | —                                         | Maximum bytes fetched per partition (10 MiB).                                                        |
| `consumer.max_concurrent_fetches`    | `3`                        | —                                         | Maximum concurrent fetch requests.                                                                   |
| `consumer.session_timeout`           | `45s`                      | —                                         | Group member failure detection timeout.                                                              |
| `consumer.heartbeat_interval`        | `3s`                       | —                                         | Must be lower than session timeout.                                                                  |
| `consumer.rebalance_timeout`         | `60s`                      | —                                         | Partition handoff deadline.                                                                          |
| `consumer.fetch_max_wait`            | `500ms`                    | —                                         | Broker long-poll maximum wait.                                                                       |
| `consumer.start_offset`              | `earliest`                 | —                                         | Reset policy only when the group has no committed offset.                                            |
| `consumer.dry_run`                   | `true`                     | `OBSERVA_PROCESSING_DRY_RUN`              | Validation-only mode; no offsets are committed. Must be `false` when Iceberg persistence is enabled. |
| `logger.level`                       | `info`                     | `OBSERVA_PROCESSING_LOGGER_LEVEL`         | `debug`, `info`, `warn`, or `error`.                                                                 |

The standalone `configs/processing.local.json` keeps Iceberg disabled and `dry_run=true`. The local
Compose deployment overrides these settings to enable the durable Iceberg processor. When
`iceberg.enabled=true`, `consumer.dry_run` must be false and the runtime requires a durable processor.

| Iceberg JSON field                    | Environment override                                                        | Purpose                                                                |
| ------------------------------------- | --------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| `iceberg.enabled`                     | `OBSERVA_PROCESSING_ICEBERG_ENABLED`                                        | Selects IcebergProcessor instead of ContractValidator-only mode.       |
| `iceberg.catalog_uri`                 | `OBSERVA_PROCESSING_ICEBERG_CATALOG_URI`                                    | Polaris REST endpoint.                                                 |
| `iceberg.catalog_name`                | `OBSERVA_PROCESSING_ICEBERG_CATALOG_NAME`                                   | Local Iceberg Go catalog alias.                                        |
| `iceberg.warehouse`                   | `OBSERVA_PROCESSING_ICEBERG_WAREHOUSE`                                      | Polaris catalog/warehouse identifier.                                  |
| `iceberg.namespace` / `iceberg.table` | `OBSERVA_PROCESSING_ICEBERG_NAMESPACE` / `OBSERVA_PROCESSING_ICEBERG_TABLE` | Target Iceberg namespace and table.                                    |
| `iceberg.client_id`                   | `OBSERVA_PROCESSING_ICEBERG_CLIENT_ID`                                      | Polaris OAuth client ID.                                               |
| `iceberg.client_secret_env`           | `OBSERVA_PROCESSING_ICEBERG_CLIENT_SECRET_ENV`                              | Name of the environment variable containing the Polaris client secret. |
| `iceberg.s3_bucket`                   | `OBSERVA_PROCESSING_ICEBERG_S3_BUCKET`                                      | Bucket used for the table location.                                    |

The REST client requests Polaris credential vending with `X-Iceberg-Access-Delegation: vended-credentials`.
Polaris returns temporary S3 credentials and endpoint configuration from its catalog storage settings.
Long-lived RustFS credentials are not passed to the processing consumer or written into Iceberg table
properties. See the [Iceberg storage LLD](../architecture/iceberg-storage.md) for the schema,
idempotency and recovery design.

## Query API configuration

The separate read-only query service is configured through environment variables (Compose supplies
these from the existing ClickHouse credentials):

| Variable                                   | Default             | Purpose                                                                      |
| ------------------------------------------ | ------------------- | ---------------------------------------------------------------------------- |
| `OBSERVA_QUERY_HTTP_ADDRESS`               | `0.0.0.0:8082`      | Internal HTTP bind address                                                   |
| `OBSERVA_QUERY_CLICKHOUSE_ENDPOINT`        | required            | ClickHouse HTTP endpoint                                                     |
| `OBSERVA_QUERY_CLICKHOUSE_DATABASE`        | `observa`           | Validated ClickHouse database identifier                                     |
| `OBSERVA_QUERY_CLICKHOUSE_TABLE`           | `normalized_events` | Validated ClickHouse table identifier                                        |
| `OBSERVA_QUERY_CLICKHOUSE_USERNAME`        | empty               | ClickHouse username                                                          |
| `OBSERVA_QUERY_CLICKHOUSE_PASSWORD`        | empty               | ClickHouse password; inject through deployment secrets outside local Compose |
| `OBSERVA_QUERY_CLICKHOUSE_REQUEST_TIMEOUT` | `10s`               | Positive ClickHouse HTTP timeout                                             |
| `OBSERVA_QUERY_MAX_PAGE_SIZE`              | `200`               | Maximum list page size (hard maximum 1000)                                   |

The service does not accept a tenant environment variable. Tenant scope comes from the verified
JWT claim forwarded by Envoy in `X-Observa-Tenant`. See the [query API README](../../services/query-api/README.md).
