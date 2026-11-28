#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"

PAUSE=${PAUSE:-30}

say "Начальное состояние"
./scripts/describe.sh

say "Останавливаем брокер kafka-2"
docker compose stop kafka-2
sleep "$PAUSE"

say "После остановки kafka-2 новые лидеры, ISR=2 == min.insync.replicas - запись все еще доступна"
kcli kafka-topics.sh --describe --topic events

say "Останавливаем брокер kafka-3"
docker compose stop kafka-3
sleep "$PAUSE"

say "После остановки kafka-3: ISR=1 < min.insync.replicas - запись остановлена"
kcli kafka-topics.sh --describe --topic events

say "Последние ошибки и предупреждения продюсера producer-1"
docker compose logs --since "${PAUSE}s" producer-1 | grep -E "FAILED|WARN" | tail -n 5 || true

say "Последние сообщения консьюмеров о DLT, недоступности и ребалансировке"
docker compose logs --since "${PAUSE}s" consumer-1 consumer-2 consumer-3 | grep -E "DLT|unavailable|REBALANCE" | tail -n 10 || true

say "Запускаем брокеры kafka-2 и kafka-3"
docker compose start kafka-2 kafka-3
sleep "$PAUSE"

say "Состояние после восстановления брокеров"
./scripts/describe.sh

say "Лидеры могут остаться распределены неравномерно до автоматического перераспределения лидеров (leader.imbalance.check.interval.seconds=300)"
say "При необходимости можно выполнить принудительный preferred leader election"
echo "./scripts/kcli.sh kafka-leader-election.sh --election-type preferred --all-topic-partitions"

say "Останавливаем продюсеров и проверяем итоговые результаты"
./scripts/stop_producers.sh
./scripts/verify.sh --wait