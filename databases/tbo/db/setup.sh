#!/bin/sh
# Creates the TBO schema and loads TBO's catalogue into a Postgres database (safe to run again).
#   connection: $DATABASE_URL (postgresql://... URL), else the local server during container start-up
#   TBO_SCHEMA (default tbo), CATALOGUE_DIR (default /catalogue)
set -e
DIR=$(cd "$(dirname "$0")" && pwd)
CONN=${DATABASE_URL:-"dbname=${POSTGRES_DB} user=${POSTGRES_USER}"}
psql "$CONN" -X -q -v ON_ERROR_STOP=1 -v schema="${TBO_SCHEMA:-tbo}" -v catalogue="${CATALOGUE_DIR:-/catalogue}" \
     -f "$DIR/schema.sql" -f "$DIR/load_catalogue.sql" -f "$DIR/schema_sync.sql" -f "$DIR/models.sql" -f "$DIR/computers.sql"
