# syntax=docker/dockerfile:1
# One parametrised image for all Tier 1 services: distroless, non-root, no shell.
# Builder tracks go.mod's language version (1.27), not the spec's older 1.24.
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
ARG SERVICE
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" \
    -o /out/service ./services/*/cmd/${SERVICE}

FROM gcr.io/distroless/static-debian12:nonroot
ARG SERVICE
# Exec form cannot expand ARG; /app/service is the fixed path, and SERVICE
# stays as a label so an image says which binary it carries.
COPY --from=build /out/service /app/service
LABEL org.opencontainers.image.title="${SERVICE}"
USER nonroot:nonroot
ENTRYPOINT ["/app/service"]
