#!/usr/bin/env bash
# Вспомогательные команды для запуска и экспериментов (по образцу seminar-06/lab.sh).
set -euo pipefail
cd "$(dirname "$0")"

# CLI-утилиты Kafka запускаем внутри первого работающего брокера: в экспериментах
# с остановкой брокеров любой из них может быть выключен.
running_broker() {
  local b
  for b in kafka1 kafka2 kafka3; do
    if [ -n "$(docker compose ps --status running -q "$b" 2>/dev/null)" ]; then
      echo "$b"
      return 0
    fi
  done
  echo 'нет запущенных брокеров Kafka' >&2
  return 1
}

kbin() {
  local b
  b=$(running_broker)
  docker compose exec -T "$b" "/opt/kafka/bin/$1" --bootstrap-server "$b:9092" "${@:2}"
}

case "${1:-help}" in
  up)        docker compose up -d --build ;;
  infra)     docker compose up -d kafka1 kafka2 kafka3 kafka-init postgres ;;
  down)      docker compose down ;;
  reset)     docker compose down -v ;;            # удаляет данные Kafka и Postgres
  ps)        docker compose ps -a ;;
  logs)      docker compose logs -f --tail=50 "${@:2}" ;;
  build)     docker compose build ;;
  verify)    docker compose run --rm --no-deps verify ;;
  topics)    kbin kafka-topics.sh --describe --exclude-internal ;;
  group)     kbin kafka-consumer-groups.sh --describe --group events-processor ;;
  members)   kbin kafka-consumer-groups.sh --describe --group events-processor --members ;;
  dlt)       kbin kafka-console-consumer.sh --topic events.dlt --from-beginning \
               --property print.headers=true --property print.key=true \
               --property print.partition=true --property print.offset=true --timeout-ms 5000 || true ;;
  psql)      docker compose exec postgres psql -U hw2 -d hw2 ;;

  # --- эксперименты ---
  kill-consumer)   docker compose kill -s SIGKILL "consumer-${2:?номер консьюмера 1..3}" ;;
  start-consumer)  docker compose up -d --no-deps "consumer-${2:?номер консьюмера 1..3}" ;;
  stop-broker)     docker compose stop "kafka${2:?номер брокера 1..3}" ;;
  start-broker)    docker compose start "kafka${2:?номер брокера 1..3}" ;;
  key-mode)        # ./hw.sh key-mode none|user_id — пересоздать продюсеры с другим KEY_MODE
                   KEY_MODE="${2:?none или user_id}" docker compose up -d --no-deps --force-recreate \
                     producer-1 producer-2 producer-3 ;;

  help|*)
    cat <<'EOF'
./hw.sh up | infra | down | reset | ps | logs [svc...] | build
./hw.sh verify | topics | group | members | dlt | psql
./hw.sh kill-consumer N | start-consumer N
./hw.sh stop-broker N   | start-broker N
./hw.sh key-mode none|user_id
EOF
    ;;
esac
