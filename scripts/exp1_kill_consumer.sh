#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"

VICTIM=${1:-consumer-2}

say "Состояние consumer group до остановки"
kcli kafka-consumer-groups.sh --describe --group events-processor

say "Принудительно завершаем $VICTIM"
docker kill -s KILL "$(docker compose ps -q "$VICTIM")"

say "Ждем 15 секунд, т.к. session.timeout.ms=10s. Координатор группы исключит $VICTIM и запустит ребалансировку"
sleep 15

say "Состояние consumer group после ребалансировки"
kcli kafka-consumer-groups.sh --describe --group events-processor

say "Логи оставшихся консьюмеров"
docker compose logs --since 30s consumer-1 consumer-2 consumer-3 | grep -E "REBALANCE|Committed" || true

say "Перезапускаем $VICTIM - произойдет еще одна ребалансировка, партиции могут вернуться к нему"
docker compose start "$VICTIM"

sleep 10

say "Логи консьюмеров после перезапуска"
docker compose logs --since 15s consumer-1 consumer-2 consumer-3 | grep -E "REBALANCE|Committed" || true

say "Останавливаем продюсеров и проверяем итоговые результаты"
./scripts/stop_producers.sh
./scripts/verify.sh --wait