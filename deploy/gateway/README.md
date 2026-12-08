# Envoy Edge Gateway

The local Compose stack uses plain Envoy from `envoy.yaml`. The repository also contains Gateway
API templates for an Envoy Gateway controller.

## Current edge behavior

- TLS terminates at Envoy.
- All `/v1/*` routes require a JWT validated against configured issuer, audience, and remote JWKS.
- JWT claims `tenant_id` and `source_id` are mapped to `X-Observa-Tenant` and `X-Observa-Source`.
- The plain Envoy configuration sets `forward: false` for the JWT provider.
- `/health/` is routed separately and does not require JWT.
- `GET /v1/applications/*`, `/v1/sessions/*`, `/v1/users/*`, and `/v1/events/*` route to the private query API; `POST /v1/events` continues to route to ingestion.
- A shared edge limit is applied through the external rate-limit service.
- The plain Envoy filter sets `failure_mode_deny: true`, so edge rate-limit check failures are
  denied rather than passed through.

Implementation: `deploy/gateway/envoy.yaml`, `deploy/local/rate-limit/config.yaml.tmpl`, and
`deploy/local/docker-compose.yml`.

## Gateway API templates

Apply the Gateway API controller and TLS Secret before rendering and applying templates. The
templates target a Kubernetes Service named `observa-ingestion` on port `8080`; this repository
does not contain that service's Kubernetes Deployment or Service manifest.

```sh
set -a
. ./.env
set +a
kubectl apply -f deploy/gateway/gatewayclass.yaml
for template in \
  deploy/gateway/gateway.yaml.tmpl \
  deploy/gateway/http-route.yaml.tmpl \
  deploy/gateway/health-route.yaml.tmpl \
  deploy/gateway/security-policy.yaml.tmpl \
  deploy/gateway/backend-traffic-policy.yaml.tmpl; do
  envsubst < "$template" | kubectl apply -f -
done
```

The templates describe gateway resources; they are not a complete Kubernetes deployment of the
ingestion service or the downstream processing/storage components. The application services and
storage are implemented separately in this repository and are documented in the
[system HLD](../../docs/architecture/hld.md).

## Gateway component boundary

This directory implements the edge gateway only. It does not itself implement event ingestion,
raw-evidence persistence, Kafka processing, Iceberg, ClickHouse, or object storage. Those
capabilities are implemented by the services and local infrastructure elsewhere in the repository.
OpenTelemetry instrumentation and Prometheus metrics are not currently implemented as part of the
gateway configuration.
