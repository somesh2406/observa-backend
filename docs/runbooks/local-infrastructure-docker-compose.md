# Local Infrastructure with Docker Compose

The authoritative local stack is `deploy/local/docker-compose.yml`.

## Storage and catalog startup order

The Iceberg dependencies are deliberately initialized in order:

1. `polaris-db` starts PostgreSQL.
2. `polaris-schema-init` idempotently creates/owns `polaris_schema` as the `polaris` database user, including when an existing PostgreSQL volume is reused.
3. `polaris-bootstrap` runs the version-matched `apache/polaris-admin-tool:1.8.0` bootstrap command against that database. This creates the Polaris metastore tables and bootstraps the `POLARIS` realm/root principal.
4. `polaris` starts only after the bootstrap job exits successfully.
5. `polaris-catalog-init` waits for Polaris health, then creates the local catalog and grants.
6. `processing-consumer` waits for catalog and RustFS bucket initialization before starting.

The Polaris Admin Tool bootstrap is idempotent. It is part of Compose startup; do not run manual SQL table DDL or a separate `docker run` command. If bootstrap fails, inspect:

```sh
docker compose logs --no-color polaris-db polaris-bootstrap polaris
```

The schema initialization script is for a fresh local PostgreSQL volume. It does not migrate an existing Polaris database. Do not delete the PostgreSQL volume to resolve a startup error without first diagnosing the schema version and preserving catalog metadata.

## Operations

Use the [Local Setup guide](../getting-started/local-setup.md) and
[Local Stack Runbook](../operations/runbook-local.md) for current ports, startup, verification,
logs, and teardown. Named volumes preserve Kafka, tenant Redis, RustFS objects, and Polaris
PostgreSQL metadata across ordinary container recreation.

The local Compose topology is a development environment, not a production HA deployment. It uses
single-node Kafka, single-node PostgreSQL, single-node RustFS, local development credentials, and
one processing-consumer replica. Production deployments require managed/high-availability services,
TLS, managed secrets, least-privilege Polaris and RustFS identities, monitoring, backup/restore
testing, and a reviewed WORM retention policy.
