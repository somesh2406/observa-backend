# Edge Gateway

The public entry point to the backend. Two forms exist in this directory:

| Form | Files | Status |
|---|---|---|
| Plain Envoy | `envoy.yaml`, `Dockerfile`, `local/` | Used by the local Compose stack |
| Kubernetes Gateway API (Envoy Gateway) | `*.yaml.tmpl`, `gatewayclass.yaml` | Templates only; no tooling in this repository renders or applies them |

## Plain Envoy (local)

`Dockerfile` builds `envoyproxy/envoy:v1.35.0`. At start it renders
`envoy.yaml` with `envsubst`, then runs Envoy.

| Concern | Behaviour |
|---|---|
| Listener | HTTPS on `:8443`, certificate from `/etc/envoy/certs/tls.{crt,key}` |
| Routes | `POST /v1/events` → `ingestion:8080` (15s timeout). `/health/*` → `ingestion:8080` (3s). Everything else → `404` |
| Edge rate limit | `POST /v1/events` calls the rate-limit service (`ratelimit:8081`, domain `observa-ingestion`). Failure mode is **deny**: if the service is down, requests are rejected |
| CORS | One allowed origin from `OBSERVA_CORS_ALLOWED_ORIGIN`; methods GET/POST/PUT/PATCH/DELETE/OPTIONS; headers `authorization`, `content-type`, `x-request-id` |
| Upstream health | Active health check on `ingestion:/health/ready` |
| Access log | JSON on stdout |
| Admin | `127.0.0.1:9901` inside the container (used by the health check) |
| Authentication | **Disabled.** The `jwt_authn` filter is commented out. Locally, ingestion uses its development identity instead |

Environment variables: `OBSERVA_CORS_ALLOWED_ORIGIN`, plus `OBSERVA_JWT_*` and
`OBSERVA_JWKS_*`, which are only used by the commented-out JWT block.

The edge limit (`OBSERVA_EDGE_RATE_LIMIT_REQUESTS` per
`OBSERVA_EDGE_RATE_LIMIT_UNIT`) is configured in
`deploy/local/rate-limit/config.yaml.tmpl` and stored in the `redis-edge`
instance. It is a coarse limit shared by all callers. Per-tenant quotas are
enforced by the ingestion service.

### Local TLS certificate

`local/tls.crt` and `local/tls.key` are a self-signed certificate for
`localhost`, `127.0.0.1` and `10.0.2.2` (Android emulator host). The private
key is not committed (`.gitignore`), so generate both files after cloning,
before starting the stack. To generate or regenerate them from
`local/localhost-cert.cnf`:

```sh
openssl req -x509 -nodes -days 365 -newkey rsa:2048 \
  -config deploy/gateway/local/localhost-cert.cnf \
  -keyout deploy/gateway/local/tls.key -out deploy/gateway/local/tls.crt
```

Use other files with `OBSERVA_GATEWAY_TLS_CERT_FILE` and
`OBSERVA_GATEWAY_TLS_KEY_FILE`. Private keys are excluded from Docker build
contexts by `.dockerignore`.

## Kubernetes Gateway API templates

These files describe the intended production edge. They contain
`${VARIABLE}` placeholders that must be rendered before applying.

| File | Resource | Content |
|---|---|---|
| `gatewayclass.yaml` | `GatewayClass observa-envoy` | Envoy Gateway controller |
| `gateway.yaml.tmpl` | `Gateway observa-edge` | HTTPS listener for `${OBSERVA_GATEWAY_HOST}` |
| `http-route.yaml.tmpl` | `HTTPRoute observa-ingestion` | `POST /v1/events` → `observa-ingestion:8080`; `GET /api/v1/actors`, `GET /api/v1/sessions`, `GET /api/v1/dashboard/overview` → `observa-query-service:8082` |
| `health-route.yaml.tmpl` | `HTTPRoute observa-health` | Unauthenticated health paths |
| `security-policy.yaml.tmpl` | `SecurityPolicy` | JWT validation against `${OBSERVA_JWKS_URL}`; copies claims `tenant_id` → `X-Observa-Tenant` and `source_id` → `X-Observa-Source` |
| `backend-traffic-policy.yaml.tmpl` | `BackendTrafficPolicy` | Shared global rate limit |

The SecurityPolicy defines how ingestion gets its trusted identity in
production. Ingestion must be reachable only through this gateway, so that
clients cannot set the identity headers themselves.
