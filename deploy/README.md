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

Postgres, NATS, Redis, and MinIO declare healthchecks; `docker compose ps` reports them. Observability (OTel Collector, Prometheus, Grafana, Tempo) is added in M6, not here.
