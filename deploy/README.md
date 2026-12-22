# Local infrastructure

`docker-compose.yml` runs the local stack. Every host-facing value (image tag, host port, credential) comes from `.env`; the compose file fails with an explicit error when a variable is unset.

## Services

| Service | Profile | Container port | Host port | Credentials |
|---|---|---|---|---|
| postgres | default | 5432 | `POSTGRES_PORT` | `POSTGRES_USER` / `POSTGRES_PASSWORD` |
| nats | default | 4222, 8222 (monitoring) | `NATS_PORT`, `NATS_HTTP_PORT` | none |
| redis | default | 6379 | `REDIS_PORT` | none |
| minio | `tier2` | 9000, 9001 (console) | `MINIO_API_PORT`, `MINIO_CONSOLE_PORT` | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| mailpit | `tier2` | 1025 (SMTP), 8025 (UI) | `MAILPIT_SMTP_PORT`, `MAILPIT_UI_PORT` | none |
| otel-collector | default | 4318 (OTLP/HTTP), 4317 (OTLP/gRPC) | `OTEL_HTTP_PORT`, `OTEL_GRPC_PORT` | none |
| tempo | default | 3200 (HTTP API) | `TEMPO_HTTP_PORT` | none |
| prometheus | default | 9090 | `PROMETHEUS_PORT` | none |
| grafana | default | 3000 | `GRAFANA_PORT` | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` |

## Databases

One Postgres instance, one database per service (ADR-001). `deploy/postgres/init/01-databases.sql` creates them on first start of an empty volume:

| Database | Service |
|---|---|
| `ledger` | ledger-service |
| `transfer` | transfer-service |
| `risk` | risk-service |
| `notification` | notification-service |
| `POSTGRES_DB` (default `bendahara`) | admin connection |

Databases are created only when the `pgdata` volume is empty. After changing the init script, run `make reset`.

## Commands

```sh
make up        # start default (Tier 1) services
make down      # stop containers, keep volumes
make reset     # stop containers and delete volumes
```

Tier 2 services on demand:

```sh
docker compose -f deploy/docker-compose.yml --env-file .env --profile tier2 up -d
```

## Health

Postgres, NATS, Redis, and MinIO declare healthchecks; `docker compose ps` reports them.

## Tracing

Services run on the host, so set `OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318/v1/traces`
in `.env` to export spans to the Collector (`deploy/otel-collector.yaml`), which forwards
them to Tempo (`deploy/tempo.yaml`). Leave it empty and tracing is a no-op: the services
start and serve normally. Sampling is `parentbased_traceidratio` with
`OTEL_TRACES_SAMPLER_ARG` (default 1.0).

## Metrics, dashboards, alerts

Prometheus (`deploy/prometheus/prometheus.yml`) scrapes the four services on the host
(`host.docker.internal:8081..8084`) and loads the alerts in `deploy/prometheus/rules/`.
Grafana provisions its Prometheus and Tempo datasources and the dashboards in
`deploy/grafana/dashboards/` from `deploy/grafana/provisioning/`, so they appear on first
start with an empty volume:

| Dashboard | URL |
|---|---|
| Transfer overview | http://localhost:3000/d/payflow-transfer-overview |
| Saga & outbox | http://localhost:3000/d/payflow-saga-outbox |
| Broker & consumer | http://localhost:3000/d/payflow-broker-consumer |
| Ledger & reconciliation | http://localhost:3000/d/payflow-ledger-reconciliation |
| Resources per service | http://localhost:3000/d/payflow-service-resources |

Login uses `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`. Alerts are validated in CI with
`promtool check rules` (pinned `prom/prometheus` image).
