#!/bin/sh
# Marquez's role and database (ADR 0018). Safe to re-run: the marquez-db service runs it at every
# `make twin-lineage-up`, because Postgres runs this folder only when its volume is new, and the
# twin's volume is older than Marquez. Here, on a new volume, it runs once like 01-dagster.sh.
set -eu
psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER:-postgres}" -v pw="$MARQUEZ_PG_PASSWORD" <<'SQL'
SELECT 'CREATE ROLE marquez LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'marquez')
\gexec
ALTER ROLE marquez PASSWORD :'pw';
SELECT 'CREATE DATABASE marquez OWNER marquez'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'marquez')
\gexec
SQL
