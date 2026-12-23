-- Polaris 1.8.0 JDBC persistence uses the schema POLARIS_SCHEMA (folded to
-- polaris_schema) but does not create it; the Admin Tool bootstrap then creates
-- its tables inside it. Every statement is idempotent, so this runs on each
-- local startup without touching existing Polaris metadata.
--
-- Run with: psql -v ON_ERROR_STOP=1 -v polaris_user=<database user> -f <this file>

CREATE SCHEMA IF NOT EXISTS polaris_schema;

ALTER SCHEMA polaris_schema OWNER TO :"polaris_user";

GRANT USAGE, CREATE ON SCHEMA polaris_schema TO :"polaris_user";
