# syntax=docker/dockerfile:1

# Shared build environment
FROM golang:1.27.3-alpine AS build-base

WORKDIR /src

RUN apk add --no-cache ca-certificates

COPY go.work go.work.sum ./
COPY libs/eventcontract ./libs/eventcontract
COPY services/ingestion ./services/ingestion
# go.work lists every workspace module; all of them must be present for any build.
COPY services/processing-consumer ./services/processing-consumer

# Build the ingestion executable
FROM build-base AS ingestion-build

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build \
    -trimpath \
    -ldflags="-s -w" \
    -o /out/ingestion \
    ./services/ingestion/cmd/ingestion

# Build the one-shot Kafka topic provisioner
FROM build-base AS topic-provisioner-build

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build \
    -trimpath \
    -ldflags="-s -w" \
    -o /out/kafka-topic-provisioner \
    ./services/ingestion/cmd/kafka-topic-provisioner

# Build the processing consumer executable
FROM build-base AS processing-consumer-build

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build \
    -trimpath \
    -ldflags="-s -w" \
    -o /out/processing-consumer \
    ./services/processing-consumer/cmd/processing-consumer

# Shared minimal runtime base
FROM alpine:3.22 AS runtime-base

RUN apk add --no-cache --upgrade ca-certificates \
    && addgroup -S observa \
    && adduser -S -G observa observa \
    && mkdir -p /app \
    && chown -R observa:observa /app

WORKDIR /app

USER observa

# Ingestion runtime image
FROM runtime-base AS ingestion

COPY --from=ingestion-build --chown=observa:observa /out/ingestion /usr/local/bin/ingestion
COPY --chown=observa:observa configs/ingestion.local.json /app/configs/ingestion.local.json

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/ingestion"]

# One-shot provisioning runtime image
FROM runtime-base AS topic-provisioner

COPY --from=topic-provisioner-build --chown=observa:observa /out/kafka-topic-provisioner /usr/local/bin/kafka-topic-provisioner

ENTRYPOINT ["/usr/local/bin/kafka-topic-provisioner"]

# Processing consumer runtime image
FROM runtime-base AS processing-consumer

COPY --from=processing-consumer-build --chown=observa:observa /out/processing-consumer /usr/local/bin/processing-consumer
COPY --chown=observa:observa configs/processing-consumer.local.json /app/configs/processing-consumer.local.json

# Health endpoints (/health/live, /health/ready); see http.address in the config.
EXPOSE 8081

ENTRYPOINT ["/usr/local/bin/processing-consumer"]
