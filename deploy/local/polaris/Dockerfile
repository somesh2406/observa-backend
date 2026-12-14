# Tooling image for the one-shot Polaris catalog setup job (curl + jq).
FROM alpine:3.22

RUN apk add --no-cache ca-certificates curl jq

USER 65534:65534

ENTRYPOINT ["/bin/sh", "/polaris/setup-catalog.sh"]
