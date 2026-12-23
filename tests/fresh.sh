#!/bin/sh
# Empties everything, starts the system and merges every supplier. Then: python3 tests/evaluate.py
set -e
cd "$(dirname "$0")/.."
docker compose down -v
docker compose up -d --build
until curl -sf localhost:8820/status >/dev/null; do sleep 1; done
for s in A B C; do
  curl -s -X POST "localhost:8820/merge/$s"; echo
  until curl -s localhost:8820/status | python3 -c "import json,sys; sys.exit(not any(j['supplier']=='$s' and j['state']=='done' for j in json.load(sys.stdin)['jobs']))"; do sleep 0.5; done
  until curl -s localhost:8820/status | python3 -c "import json,sys; sys.exit(json.load(sys.stdin)['totals']['hotels_waiting_for_photos'] > 5)"; do sleep 1; done
done
until curl -sf localhost:8850/status >/dev/null; do sleep 1; done
for s in X Y Z; do curl -s -X POST "localhost:8850/merge/$s"; echo; done
