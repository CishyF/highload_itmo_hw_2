#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"
say "docker compose stop producer-1 producer-2 producer-3"
docker compose stop producer-1 producer-2 producer-3
docker compose logs producer-1 producer-2 producer-3 | grep -E "SIGTERM|Producer closed" || true
