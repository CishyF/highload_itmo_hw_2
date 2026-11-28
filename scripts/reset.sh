#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"
say "docker compose down -v"
docker compose down -v --remove-orphans
say "docker compose up -d --build (KEY_MODE=${KEY_MODE:-user_id})"
docker compose up -d --build
docker compose logs kafka-init | tail -n 12
