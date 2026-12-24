#!/bin/sh
# Starts a service on the database the system uses, and starts it again when that database changes.
#
#   with-db.sh VARIABLE command [args...]          (the entrypoint of a service in docker-compose.yml)
#
# VARIABLE is the setting the service reads its PostgreSQL URL from (DATABASE_URL, TBO_URL). The database is, in this order:
#   1. /config/database.url: one line, postgresql://USER:PASSWORD@HOST:PORT/DB, written by the console's Settings (Save & connect)
#   2. the value docker compose gave VARIABLE: TBO_DATABASE_URL from .env, else the bundled database (tbo-db)
# Whatever follows "?" in the value docker compose gave (for example ?options=-csearch_path%3Dtbo) is kept with a URL from the file.
#
# With no file the service runs exactly as without this script. When the file changes (checked every 2 s), the service is
# stopped (SIGTERM, then waited for) and started again on the new database, once tbo-init has set that database up
# (/config/ready holds the checksum of the URL it set up last; at most READY_WAIT_S seconds are waited).
# docker stop (SIGTERM, SIGINT) goes to the service. If the service ends on its own, this script ends with its exit code, so the
# restart policy in docker-compose.yml works as before.
VAR=$1
shift
[ -n "$VAR" ] && [ $# -gt 0 ] || { echo "usage: with-db.sh VARIABLE command [args...]" >&2; exit 2; }
FILE=${DB_FILE:-/config/database.url}
READY=${READY_FILE:-/config/ready}
WAIT=${READY_WAIT_S:-120}
eval "GIVEN=\${$VAR:-}"
case "$GIVEN" in *\?*) SUFFIX="?${GIVEN#*\?}" ;; *) SUFFIX= ;; esac

chosen() {                                       # the URL from the file, or nothing
  [ -s "$FILE" ] || return 0
  head -n 1 "$FILE" 2>/dev/null | tr -d ' \t\r\n'
}
where() {                                        # host, port and database of a URL, never its password
  echo "$1" | sed -e 's|^[a-z]*://||' -e 's|^[^@]*@||' -e 's|?.*$||'
}
sum() { printf '%s' "$1" | md5sum | cut -d' ' -f1; }

wait_ready() {                                   # until tbo-init has set up this database
  want=$(sum "$1")
  i=0
  while [ "$(cat "$READY" 2>/dev/null)" != "$want" ] && [ "$i" -lt "$WAIT" ]; do
    sleep 1
    i=$((i + 1))
  done
  [ "$i" -lt "$WAIT" ] || echo "with-db: tbo-init has not set up $(where "$1") after ${WAIT} s; starting anyway" >&2
}

child=
stop_child() {
  [ -n "$child" ] && kill -TERM "$child" 2>/dev/null
  [ -n "$child" ] && wait "$child"
}
on_signal() {
  sig=$1
  [ -n "$child" ] && kill "-$sig" "$child" 2>/dev/null
  [ -n "$child" ] && wait "$child"
  code=$?
  exit "$code"
}
trap 'on_signal TERM' TERM
trap 'on_signal INT' INT

while :; do
  url=$(chosen)
  if [ -n "$url" ]; then
    wait_ready "$url"
    export "$VAR=$url$SUFFIX"
    echo "with-db: $VAR = the database chosen in the console: $(where "$url")"
  else
    export "$VAR=$GIVEN"
  fi
  "$@" &
  child=$!
  while kill -0 "$child" 2>/dev/null; do
    sleep 2 &
    wait $!
    [ "$(chosen)" = "$url" ] && continue
    echo "with-db: the database changed: stopping the service and starting it again"
    stop_child
    child=
    continue 2
  done
  wait "$child"
  exit $?
done
