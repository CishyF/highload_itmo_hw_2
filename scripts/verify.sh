#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"
[ -f .env ] && set -a && source .env && set +a
docker compose run --rm -T verify "$@"
