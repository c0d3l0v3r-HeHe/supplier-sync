#!/bin/sh
# Load the TBO schema and catalogue into ANY Postgres (another server, Supabase, ...), without installing psql:
# it runs psql from the postgres:16 image already used by docker-compose.yml.
#
#   DATABASE_URL='postgresql://USER:PASSWORD@HOST:5432/DBNAME?sslmode=require' ./db/load.sh [schema]
#
# The URL is read from the environment (not the command line), so it does not show up in the process list.
set -e
[ -n "$DATABASE_URL" ] || { echo "set DATABASE_URL first (see the comment at the top of this file)"; exit 1; }
HERE=$(cd "$(dirname "$0")/.." && pwd)
docker run --rm --network host -e DATABASE_URL -e TBO_SCHEMA="${1:-${TBO_SCHEMA:-tbo}}" -e CATALOGUE_DIR=/catalogue \
  -v "$HERE/db:/tbo-db:ro" -v "$HERE/catalogue:/catalogue:ro" postgres:16 sh /tbo-db/setup.sh
