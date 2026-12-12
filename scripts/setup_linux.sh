#!/usr/bin/env bash
# One-shot local setup for Linux/macOS (and Git Bash on Windows).
# Starts Postgres via docker compose and waits until it is healthy.
# The initdb script (docker/initdb/01_init.sh) runs automatically on the
# first boot of an empty pgdata volume, so nothing extra is needed here.
set -euo pipefail

cd "$(dirname "$0")/.."

if [ ! -f .env ]; then
  cp .env.example .env
  echo "==> created .env from .env.example (edit it if needed)"
fi

DATASET="${DATASET:-dev}"
echo "==> dataset: $DATASET"

docker compose --profile etl up -d postgres

echo "==> waiting for postgres to become healthy..."
for i in $(seq 1 60); do
  status=$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q postgres)" 2>/dev/null || echo starting)
  if [ "$status" = "healthy" ]; then
    echo "postgres is healthy"
    break
  fi
  sleep 2
  if [ "$i" -eq 60 ]; then
    echo "ERROR: postgres did not become healthy in time" >&2
    docker compose logs postgres >&2
    exit 1
  fi
done

echo "==> done. Postgres is on 127.0.0.1:5432"
