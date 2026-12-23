#!/bin/sh
# Lets workers on other computers of the local network join this system, or stops that.
#   sh node-agent/remote.sh on [ADDRESS]   open Kafka, TBO's database and the trainer at ADDRESS (default: this computer's
#                                          address on the local network), and export the images other computers need
#   sh node-agent/remote.sh off            only this computer again (workers on other computers stop getting work)
#   sh node-agent/remote.sh export         export the worker and node agent images again (after a rebuild)
#   sh node-agent/remote.sh status
# It writes MAIN_HOST and COMPOSE_FILE into .env and recreates kafka, tbo-db, trainer and console; the data stays.
set -e
cd "$(dirname "$0")/.."
touch .env

setenv() {   # setenv KEY VALUE   (no VALUE: remove KEY)
  grep -v "^$1=" .env > .env.tmp || true
  [ -n "$2" ] && echo "$1=$2" >> .env.tmp
  mv .env.tmp .env
}

export_images() {
  docker image inspect hackvoyage/sync-worker >/dev/null 2>&1 || docker compose build worker
  docker build -q -t hackvoyage/node-agent node-agent >/dev/null
  for i in sync-worker node-agent; do
    echo "exporting hackvoyage/$i ..."
    docker save "hackvoyage/$i" | gzip -1 > "node-agent/share/$i.tar.gz.tmp"
    mv "node-agent/share/$i.tar.gz.tmp" "node-agent/share/$i.tar.gz"
  done
  docker image inspect -f '{{.Id}}' hackvoyage/sync-worker > node-agent/share/sync-worker.id   # agents re-download when this changes
  ls -lh node-agent/share/*.tar.gz
}

case "${1:-}" in
  on)
    ADDR=${2:-$(ip -4 route get 1.1.1.1 2>/dev/null | sed -n 's/.* src \([0-9.]*\).*/\1/p')}
    [ -n "$ADDR" ] || { echo "could not find this computer's address on the local network: give it, e.g. sh node-agent/remote.sh on 192.168.1.10" >&2; exit 1; }
    setenv MAIN_HOST "$ADDR"
    setenv COMPOSE_FILE "docker-compose.yml:docker-compose.remote.yml"
    export_images
    docker compose up -d kafka tbo-db trainer console
    NET=$(echo "$ADDR" | cut -d. -f1-3).0/24
    TBO_DB_PORT=$(sed -n 's/^TBO_DB_PORT=//p' .env); TRAINER_PORT=$(sed -n 's/^TRAINER_PORT=//p' .env)
    AGENT_PORT=$(sed -n 's/^AGENT_PORT=//p' .env)
    PORTS="29092,${TBO_DB_PORT:-5434},${TRAINER_PORT:-8860},${AGENT_PORT:-8880}"
    cat <<MSG

Open to the local network at $ADDR: Kafka 29092, TBO's database ${TBO_DB_PORT:-5434}, trainer ${TRAINER_PORT:-8860}.
Other computers' agents call in on port ${AGENT_PORT:-8880} (the console's pages stay on 127.0.0.1).
Next: on the other computer run the install command shown in console > Settings > Computers; it appears there under
"Waiting to be added" within seconds. The other computer needs no open port: its agent only connects out.

Firewall (recommended). Docker's published ports bypass ufw, so filter them in Docker's own chain, admitting only $NET:
  sudo iptables -I DOCKER-USER -p tcp -m conntrack --ctorigdstport 29092 ! -s $NET -j DROP
  sudo iptables -I DOCKER-USER -p tcp -m conntrack --ctorigdstport ${TBO_DB_PORT:-5434} ! -s $NET -j DROP
  sudo iptables -I DOCKER-USER -p tcp -m conntrack --ctorigdstport ${TRAINER_PORT:-8860} ! -s $NET -j DROP
  sudo iptables -I DOCKER-USER -p tcp -m conntrack --ctorigdstport ${AGENT_PORT:-8880} ! -s $NET -j DROP
And for anything not run by Docker (ufw):
  sudo ufw allow from $NET to any port $PORTS proto tcp
MSG
    ;;
  off)
    setenv MAIN_HOST ""
    setenv COMPOSE_FILE ""
    docker compose up -d kafka tbo-db trainer console
    echo "Only this computer again. Workers on other computers keep trying to connect until they are removed in the console or stopped there."
    ;;
  export) export_images ;;
  status)
    A=$(sed -n 's/^MAIN_HOST=//p' .env)
    if [ -n "$A" ]; then echo "on: $A"; else echo "off"; fi
    ls -lh node-agent/share/*.tar.gz 2>/dev/null || echo "no exported images (sh node-agent/remote.sh export)"
    ;;
  *) echo "usage: sh node-agent/remote.sh on [ADDRESS] | off | export | status" >&2; exit 2 ;;
esac
