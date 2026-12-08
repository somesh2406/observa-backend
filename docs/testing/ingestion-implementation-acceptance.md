# Ingestion Service — Implementation Acceptance Record

## Test coverage present in source

- Event contract unit tests: `libs/eventcontract/event_test.go`.
- HTTP handler tests: `services/ingestion/internal/ingestion/handler_test.go`.
- Configuration tests: `services/ingestion/internal/config/config_test.go`.
- Redis limiter tests: `services/ingestion/internal/ratelimit/limiter_test.go`.
- Vault adapter tests: `services/ingestion/internal/secrets/vault_test.go`.
- Kafka publisher tests and opt-in broker integration test:
  `services/ingestion/internal/publisher/publisher_test.go` and
  `services/ingestion/internal/publisher/kafka_integration_test.go`.
- Topic catalogue tests: `services/ingestion/internal/kafkatopics/catalogue_test.go`.
- Compose smoke test: `scripts/test-integration.sh`.

The limiter tests are Redis integration tests and skip unless `OBSERVA_TEST_REDIS_ADDR` is set.
There is no in-memory limiter implementation.

## Raw evidence storage coverage

The ingestion raw-evidence implementation adds:

- `services/ingestion/internal/evidence/s3_test.go` — S3-compatible request signing, exact body bytes,
  unique key layout, version ID capture, and object-store error handling.
- Handler tests proving that evidence persistence failure prevents Kafka publication, the original
  request bytes are preserved, the versioned evidence reference reaches Kafka, and readiness fails
  when the evidence store is unavailable.
- Publisher tests for complete evidence-header propagation and rejection of partial references.
- Processing-consumer tests for evidence-reference completeness, Kafka value digest/size matching,
  additive Iceberg schema fields, and permanent classification of malformed references.
- Configuration tests for enabled raw evidence storage.

The Docker-backed end-to-end path still needs to be exercised against the configured RustFS version
and a valid authenticated event. The local stack's bucket initializer creates a separate versioned,
COMPLIANCE-locked raw-evidence bucket and configures lifecycle expiry after the configured retention.

## Commands

```sh
make test
make vet
make schema-check
make local-up
make test-integration
make local-down
```

The integration smoke test verifies liveness, readiness, and unauthenticated JWT rejection. It
does not mint a valid token or prove successful authenticated publishing.

## Toolchain and environment

The workspace and ingestion module declare Go `1.27.3` (`go.work:1-3`,
`services/ingestion/go.mod:1-3`). A successful execution of these commands depends on the local
Go toolchain, Docker, and external infrastructure being available; this record does not claim
that those commands were executed as part of this documentation revision.
