#!/usr/bin/env bash
# Start/stop a throwaway PostgreSQL (logical replication enabled) and Redis
# WITHOUT Docker. Handy for running the integration test-suite on a machine
# where PostgreSQL 14+ and redis-server are installed (e.g. `apt install postgresql redis-server`).
#
#   scripts/local-infra.sh start   # idempotent
#   scripts/local-infra.sh stop
#
# Ports: Postgres 5433, Redis 6380 (so it never clashes with a system install).
set -euo pipefail

PGPORT="${WALFLOW_TEST_PG_PORT:-5433}"
REDIS_PORT="${WALFLOW_TEST_REDIS_PORT:-6380}"
PGDATA="${WALFLOW_TEST_PGDATA:-/tmp/walflow-pgdata}"
PGBIN="$(ls -d /usr/lib/postgresql/*/bin 2>/dev/null | sort -V | tail -1 || true)"
[ -z "$PGBIN" ] && PGBIN="$(dirname "$(command -v pg_ctl)")"

as_pg() {  # postgres refuses to run as root
  if [ "$(id -u)" = "0" ]; then su postgres -c "$*"; else bash -c "$*"; fi
}

start() {
  if [ ! -d "$PGDATA/base" ]; then
    mkdir -p "$PGDATA"; [ "$(id -u)" = "0" ] && chown postgres:postgres "$PGDATA"
    as_pg "$PGBIN/initdb -D $PGDATA -A trust -U postgres >/dev/null"
    cat >> "$PGDATA/postgresql.conf" <<CONF
port = $PGPORT
listen_addresses = '127.0.0.1'
wal_level = logical
max_replication_slots = 20
max_wal_senders = 20
unix_socket_directories = '/tmp'
fsync = off
CONF
    echo "host replication all 127.0.0.1/32 trust" >> "$PGDATA/pg_hba.conf"
  fi
  as_pg "$PGBIN/pg_ctl -D $PGDATA status >/dev/null 2>&1 || $PGBIN/pg_ctl -D $PGDATA -l /tmp/walflow-pg.log -w start >/dev/null"
  redis-cli -p "$REDIS_PORT" ping >/dev/null 2>&1 || \
    redis-server --port "$REDIS_PORT" --daemonize yes --save "" --appendonly no >/dev/null
  for _ in $(seq 1 20); do redis-cli -p "$REDIS_PORT" ping >/dev/null 2>&1 && break; sleep 0.2; done
  echo "postgres: postgresql://postgres@127.0.0.1:$PGPORT/postgres  redis: redis://127.0.0.1:$REDIS_PORT/0"
}

stop() {
  as_pg "$PGBIN/pg_ctl -D $PGDATA -m fast stop >/dev/null 2>&1 || true"
  redis-cli -p "$REDIS_PORT" shutdown nosave >/dev/null 2>&1 || true
}

case "${1:-start}" in start) start ;; stop) stop ;; *) echo "usage: $0 start|stop"; exit 1 ;; esac
