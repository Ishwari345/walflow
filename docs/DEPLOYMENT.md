# Deployment

## Docker Compose (reference stack)

```bash
docker compose -f deploy/compose.yml up --build -d          # postgres, redis, walflow, prometheus, grafana
docker compose -f deploy/compose.yml --profile demo up      # + FinOps generator/consumer
docker compose -f deploy/compose.yml down -v
```

Services and ports: Postgres 5432, Redis 6379, walflow API 8080, Prometheus 9090, Grafana 3000 (admin/admin).
Configuration lives in `deploy/walflow.docker.yaml`; secrets are environment variables (`WALFLOW_PG_DSN`,
`WALFLOW_REDIS_URL`, `WALFLOW_API_TOKEN`, `WALFLOW_MASK_SALT`). **Change the demo defaults before any real use.**

Notes baked into the compose file: Postgres starts with `wal_level=logical` and `max_slot_wal_keep_size`;
Redis uses AOF so the checkpoint and DLQ survive restarts; walflow has `stop_grace_period: 40s` (> `drain_timeout`).

## A single VM

1. Install Docker, copy the repo (or just `deploy/` and a built image) to the VM.
2. Point `source.dsn` at your Postgres (managed or self-hosted; see `docs/OPERATIONS.md` prerequisites).
3. `docker compose -f deploy/compose.yml up -d walflow redis prometheus grafana` (drop the bundled `postgres` service).
4. Put the API behind a reverse proxy with TLS; restrict `/metrics` to your Prometheus.

Run the image directly:

```bash
docker build -f deploy/docker/Dockerfile -t walflow .
docker run -d --name walflow -p 8080:8080 \
  -e WALFLOW_PG_DSN='postgresql://walflow:…@db.internal:5432/app?sslmode=require' \
  -v $PWD/walflow.yaml:/etc/walflow/walflow.yaml:ro walflow
```

## Kubernetes (guidance)

A slot allows one consumer, so run **one replica** with `strategy: Recreate` (a rolling update would briefly run
two). Use the readiness probe `/ready` and liveness `/health`, `terminationGracePeriodSeconds` greater than
`engine.drain_timeout`, and a `ServiceMonitor`/scrape annotation for `/metrics`. Keep the config in a ConfigMap and
secrets in a Secret exposed as environment variables.

## Verification status of these artifacts

The wheel build, a clean-virtualenv install, the CLI, the config files and the full demo flow (generator → Postgres →
walflow → Redis → consumer, with masking and graceful shutdown) were exercised against a real PostgreSQL 16 and
Redis 7. The Dockerfile and Compose file are validated for syntax but were **not built or run** in the environment
used to develop this project (no Docker daemon): run `docker compose … up --build` once and fix anything that is
environment-specific. CI (`.github/workflows/ci.yml`) builds the image on every push.
