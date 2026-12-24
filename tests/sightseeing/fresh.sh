#!/bin/sh
# Empties the sightseeing side only and starts it again: schema sightseeing in TBO's database, the topics tour.*, the workers'
# consumer group, and the databases of the sightseeing suppliers P, Q and R. Hotels and Kafka's other topics are not touched.
#   sh tests/sightseeing/fresh.sh                     empty, start
#   sh tests/sightseeing/fresh.sh --merge             empty, start, then merge P, Q and R
#   sh tests/sightseeing/fresh.sh --models [--merge]  also forget the retrained tour model versions (volume sightseeing-models)
set -e
cd "$(dirname "$0")/../.."
MERGE= MODELS=
for a in "$@"; do case "$a" in --merge) MERGE=1 ;; --models) MODELS=1 ;; *) echo "usage: sh tests/sightseeing/fresh.sh [--merge] [--models]" >&2; exit 2 ;; esac; done
[ -f .env ] && . ./.env
PROJECT=${COMPOSE_PROJECT_NAME:-supplier-sync}
ING="localhost:${SIGHTSEEING_INGESTOR_PORT:-8822}"
SUPPLIERS="sightseeing-supplier-p sightseeing-supplier-q sightseeing-supplier-r"
SERVICES=$(docker compose config --services | grep '^sightseeing-' | grep -v supplier | tr '\n' ' ')
docker compose stop $SERVICES $SUPPLIERS
docker compose rm -f $SUPPLIERS >/dev/null
for s in p q r; do docker volume rm -f "${PROJECT}_sightseeing-supplier-$s" >/dev/null; done
if [ -n "$MODELS" ]; then docker compose rm -f $SERVICES >/dev/null; docker volume rm -f "${PROJECT}_sightseeing-models" >/dev/null; fi
docker compose exec -T tbo-db psql -q -U tbo -d tbo -c "DROP SCHEMA IF EXISTS sightseeing CASCADE"
K="docker compose exec -T kafka /opt/kafka/bin"
$K/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --delete --group sightseeing-workers >/dev/null 2>&1 || true
for t in tour.db tour.batch tour.stream; do $K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --if-exists --topic "$t"; done
until [ -z "$($K/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep '^tour\.')" ]; do sleep 1; done
docker compose up -d --build $SERVICES $SUPPLIERS
until curl -sf "$ING/status" >/dev/null; do sleep 1; done
echo "sightseeing started empty"
[ -n "$MERGE" ] || exit 0
for s in P Q R; do
  curl -s -X POST "$ING/merge/$s"; echo
  until curl -s "$ING/status" | python3 -c "import json,sys; sys.exit(not any(j['supplier']=='$s' and j['state']=='done' for j in json.load(sys.stdin)['jobs']))"; do sleep 0.5; done
done
echo "P, Q and R merged"
