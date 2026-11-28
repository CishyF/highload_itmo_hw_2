#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

ts() { date '+%H:%M:%S'; }
say() { printf '\n\033[1;36m[%s] %s\033[0m\n' "$(ts)" "$*"; }

running_broker() {
  for b in kafka-1 kafka-2 kafka-3; do
    if [ "$(docker compose ps -q --status running "$b")" != "" ]; then echo "$b"; return; fi
  done
  echo "Брокеры остановлены" >&2; return 1
}

kcli() {
  local tool=$1; shift
  docker compose exec -T "$(running_broker)" "/opt/kafka/bin/$tool" --bootstrap-server localhost:19092 "$@"
}
