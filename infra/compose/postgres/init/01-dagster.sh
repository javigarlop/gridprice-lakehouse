#!/bin/sh
# Runs once, when the Postgres volume is empty. Each tool gets its own role and database
# (Marquez joins in Phase 4).
set -eu
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" -v pw="$DAGSTER_PG_PASSWORD" <<'SQL'
CREATE ROLE dagster LOGIN PASSWORD :'pw';
CREATE DATABASE dagster OWNER dagster;
SQL
