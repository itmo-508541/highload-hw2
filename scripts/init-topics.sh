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

# TODO(студент): создайте топики events и events.dlt.
#   Параметры (число партиций, replication factor, конфиги топика) берите из
#   условия задания, но сформулируйте для себя, зачем нужен каждый из них.
#   Конфиг топика передаётся так: create_topic NAME P RF --config key=value
#
# create_topic events      ...
# create_topic events.dlt  ...

echo "--- topics ---"
"$KT" --bootstrap-server "$BOOTSTRAP" --describe --exclude-internal
