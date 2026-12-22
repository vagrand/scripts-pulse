#!/bin/sh
set -e

DB_PORT="${DB_PORT:-5432}"
DB_SSLMODE="${DB_SSLMODE:-disable}"
DSN="postgres://${DB_USER}:${DB_PASSWORD}@${DB_HOST}:${DB_PORT}/${DB_NAME}?sslmode=${DB_SSLMODE}"

i=0
until /app/migrate -database "$DSN" -path /app/migrations -verbose up; do
  i=$((i + 1))
  if [ "$i" -ge 30 ]; then
    echo "migrations failed" >&2
    exit 1
  fi
  echo "waiting for database ($i)"
  sleep 1
done

exec "$@"
