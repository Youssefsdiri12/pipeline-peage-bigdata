#!/usr/bin/env bash
set -euo pipefail

HOST="${CASSANDRA_HOST:-cassandra}"
PORT="${CASSANDRA_PORT:-9042}"

echo "Attente de Cassandra sur ${HOST}:${PORT}..."
until cqlsh "$HOST" "$PORT" -e "DESCRIBE KEYSPACES" >/dev/null 2>&1; do
  sleep 3
done

# Retire un eventuel retour chariot Windows avant d'executer le schema.
sed 's/\r$//' /schema/init.cql > /tmp/init.cql
cqlsh "$HOST" "$PORT" -f /tmp/init.cql
echo "Schema Cassandra pret : keyspace peage (3 tables)."
