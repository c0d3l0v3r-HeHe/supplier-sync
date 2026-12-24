#!/bin/sh
# tbo-init (docker-compose.yml): sets up the database the system uses, at start and whenever the console chooses another one.
#
# The database: /config/database.url if it has a line (the console's Settings, Save & connect), else DATABASE_URL as docker compose
# gives it (TBO_DATABASE_URL from .env, else the bundled tbo-db). Where TBO's schema or catalogue is missing it runs
# databases/tbo/db/setup.sh (mounted at /tbo-db), which creates what is missing and loads the catalogue into an empty hotel table.
# A database that already has both is not touched. Then it writes the URL's checksum to /config/ready: the services wait for that
# before they start on a newly chosen database (config/with-db.sh). The sightseeing schema and the mediator's are created by
# those services themselves when they start.
FILE=${DB_FILE:-/config/database.url}
READY=${READY_FILE:-/config/ready}
GIVEN=$DATABASE_URL

chosen() {
  [ -s "$FILE" ] || return 0
  head -n 1 "$FILE" 2>/dev/null | tr -d ' \t\r\n'
}
where() { echo "$1" | sed -e 's|^[a-z]*://||' -e 's|^[^@]*@||' -e 's|?.*$||'; }
sum() { printf '%s' "$1" | md5sum | cut -d' ' -f1; }

set_up() {                                       # 0: the database has TBO's schema and catalogue now
  there=$(psql "$1" -XtAc "SELECT to_regclass('tbo.computer') IS NOT NULL AND EXISTS (SELECT 1 FROM tbo.meta WHERE k = 'catalogue_loaded_at')" 2>/dev/null)
  if [ "$there" = t ]; then
    echo "tbo-init: $(where "$1") has TBO's schema and catalogue: nothing to do"
    return 0
  fi
  psql "$1" -XtAc "SELECT 1" >/dev/null 2>&1 || { echo "tbo-init: $(where "$1") does not answer" >&2; return 1; }
  echo "tbo-init: $(where "$1"): creating TBO's schema and loading the catalogue"
  DATABASE_URL=$1 sh /tbo-db/setup.sh
}

trap 'exit 0' TERM INT
last=
while :; do
  url=$(chosen)
  [ -n "$url" ] || url=$GIVEN
  if [ "$url" != "$last" ]; then
    if set_up "$url"; then
      sum "$url" > "$READY.tmp" && mv "$READY.tmp" "$READY"
      touch /tmp/ready                           # the healthcheck: the first database is set up
      last=$url
    else
      sleep 3
      continue
    fi
  fi
  sleep 2 &
  wait $!
done
