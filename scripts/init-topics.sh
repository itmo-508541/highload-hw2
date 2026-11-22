#!/usr/bin/env bash
# Одноразовый скрипт сервиса kafka-init: создаёт топики и завершается.
# Запускается из docker-compose.yaml после того, как все три брокера healthy.
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka1:9092,kafka2:9092,kafka3:9092}"
KT=/opt/kafka/bin/kafka-topics.sh

# create_topic NAME PARTITIONS REPLICATION_FACTOR [--config key=value ...]
# --if-not-exists делает повторный запуск безопасным.
create_topic() {
  local name="$1" partitions="$2" rf="$3"
  shift 3
  echo "create topic: $name partitions=$partitions rf=$rf $*"
  "$KT" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor "$rf" "$@"
}

# 3 партиции, replication factor 3, min.insync.replicas=2
# - minISR=1 не подходит, потому что при падении этого брокера после записи, обработка и чтение событий будет блокироваться.
# - minISR=2 защищает от остановки партиции в момент падения после подтверждения записи, а не от остановки вообще.
# - minISR=3 не подходит, потому что при падении одного брокера запись событий будет блокироваться.
create_topic events     3 3 --config min.insync.replicas=2
# 3 партиции, replication factor 3, min.insync.replicas=2
# - тоже самое нужно сделать и для dead letter.
create_topic events.dlt 3 3 --config min.insync.replicas=2

echo "--- topics ---"
"$KT" --bootstrap-server "$BOOTSTRAP" --describe --exclude-internal
