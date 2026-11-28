#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"

DURATION=${DURATION:-60}

KEY_MODE=none ./scripts/reset.sh

say "Генерация событий с KEY_MODE=none в течение ${DURATION} сек."

sleep "$DURATION"

./scripts/stop_producers.sh

./scripts/verify.sh --wait