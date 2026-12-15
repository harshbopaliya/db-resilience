#!/bin/bash
# Runs once on the primary's first boot (docker-entrypoint-initdb.d).
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replpass';
CREATE ROLE app WITH LOGIN PASSWORD 'apppass';
GRANT ALL ON SCHEMA public TO app;
GRANT pg_read_all_stats TO app;
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
SQL

echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
