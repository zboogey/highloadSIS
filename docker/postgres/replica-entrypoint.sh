#!/bin/bash
set -euo pipefail
PRIMARY_HOST="${PRIMARY_HOST:-postgres}"
PRIMARY_USER="${PRIMARY_USER:-imagehost}"
PRIMARY_PASSWORD="${PRIMARY_PASSWORD:-imagehost}"
REPLICATION_PASSWORD="${REPLICATION_PASSWORD:-replicator}"
SLOT="${REPLICATION_SLOT:-replica1}"

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  mkdir -p "$PGDATA"
  chown -R postgres:postgres "$PGDATA"
  chmod 700 "$PGDATA"
  until pg_isready -h "$PRIMARY_HOST" -q; do sleep 1; done
  PGPASSWORD="$PRIMARY_PASSWORD" psql -h "$PRIMARY_HOST" -U "$PRIMARY_USER" -d postgres -v ON_ERROR_STOP=1 -q <<SQL
DO \$\$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'replicator') THEN
    CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD '${REPLICATION_PASSWORD}';
  END IF;
END \$\$;
SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '${SLOT}' AND NOT active;
SQL
  export PGPASSWORD="$REPLICATION_PASSWORD"
  until gosu postgres pg_basebackup -h "$PRIMARY_HOST" -U replicator -D "$PGDATA" \
        -X stream -R -C -S "$SLOT" -c fast -P; do
    echo "pg_basebackup failed, retrying"
    find "$PGDATA" -mindepth 1 -delete
    sleep 2
  done
fi

exec gosu postgres postgres "$@"
