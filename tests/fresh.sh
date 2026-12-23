#!/bin/sh
# Empties everything, starts the system and merges every supplier. Then: python3 tests/evaluate.py
#   --empty  stop before the merges: TBO holds only its own catalogue (with its gaps), no supplier data
set -e
cd "$(dirname "$0")/.."
case "${1:-}" in
  "") EMPTY= ;;
  --empty) EMPTY=1 ;;
  *) echo "usage: sh tests/fresh.sh [--empty]" >&2; exit 2 ;;
esac
[ -f .env ] && . ./.env
ING="localhost:${INGESTOR_PORT:-8820}" TOURS="localhost:${TOURS_PORT:-8850}"
docker compose down -v
docker compose up -d --build
until curl -sf "$ING/status" >/dev/null; do sleep 1; done
until curl -sf "$TOURS/status" >/dev/null; do sleep 1; done
if [ -n "$EMPTY" ]; then
  echo "Started empty: TBO's own catalogue only, nothing merged."
  exit 0
fi
for s in A B C; do
  curl -s -X POST "$ING/merge/$s"; echo
  until curl -s "$ING/status" | python3 -c "import json,sys; sys.exit(not any(j['supplier']=='$s' and j['state']=='done' for j in json.load(sys.stdin)['jobs']))"; do sleep 0.5; done
  until curl -s "$ING/status" | python3 -c "import json,sys; sys.exit(json.load(sys.stdin)['totals']['hotels_waiting_for_photos'] > 5)"; do sleep 1; done
done
for s in X Y Z; do curl -s -X POST "$TOURS/merge/$s"; echo; done
