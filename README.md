# HW2. Очередь Kafka

Модельная система генерации и обработки событий: кластер Kafka (3 брокера, KRaft), 3 продюсера, consumer group `events-processor` из 3 консьюмеров, sink в Postgres, скрипт `verify` и эксперименты с отказами.

Стек: Python 3.12 + `confluent-kafka` (как на семинаре 6), Postgres 17, `apache/kafka:4.1.2`.

## Быстрый старт

```bash
cp .env.example .env        # впишите GITHUB_LOGIN
./hw.sh up                  # сборка и запуск всего стенда
./hw.sh ps                  # состояние контейнеров
./hw.sh logs consumer-1     # логи пода
./hw.sh verify              # проверка sink и events.dlt
./hw.sh reset               # остановить и удалить данные (Kafka + Postgres)
```

Все команды: `./hw.sh help`. С хоста к брокерам можно подключиться по адресам `localhost:19092,localhost:29092,localhost:39092`, к Postgres — по `localhost:15432` (логин, пароль и база — `hw2`).

## Структура

| Файл | Что внутри |
|---|---|
| `docker-compose.yaml` | 3 брокера KRaft, `kafka-init`, `postgres`, `producer-1..3`, `consumer-1..3`, `verify` (профиль `tools`) |
| `scripts/init-topics.sh` | Одноразовый скрипт сервиса `kafka-init`: создание топиков |
| `sql/init.sql` | Схема sink |
| `app/events.py` | Модель события и генератор (user_id, seq, около 2% ядовитых) |
| `app/producer.py` | Под-продюсер |
| `app/consumer.py` | Под-консьюмер: цикл poll, эмуляция обработки, колбэки ребаланса |
| `app/sink.py` | Запись в Postgres |
| `app/verify.py` | CLI verify: загрузка sink и DLT, печать результата |
| `app/common.py` | JSON-логи, переменные окружения, остановка по SIGTERM |
| `hw.sh` | Команды запуска и экспериментов |
| `docs/screenshots/` | Скриншоты для отчёта |

## Граница использования AI

По условию AI можно использовать для несодержательной части. Каркас сделан по материалам `seminar-06` и включает:

- compose с брокерами, listeners и ограничением heap; сервисы и проброс параметров;
- Dockerfile, генератор событий, цикл продюсера и консьюмера, логи, статистику;
- схему sink без дедупликации, чтение DLT и вывод для verify.

| Где | Что |
|---|---|
| `scripts/init-topics.sh` | Топики `events` и `events.dlt`: партиции, RF, `min.insync.replicas` |
| `app/producer.py` → `producer_config` | `acks=all`, `enable.idempotence=true` и понимание, что они дают |
| `app/producer.py` → `message_key` | Ключ сообщения при `KEY_MODE=user_id` и `KEY_MODE=none` |
| `app/producer.py` → `on_delivery` | Логирование ошибок отправки |
| `app/producer.py` → конец `run()` | Досылка буфера при SIGTERM |
| `app/consumer.py` → `consumer_config` | Отключение автокоммита, выбор `auto.offset.reset` |
| `app/consumer.py` → `handle` | Коммит после записи в sink; повторы (3 попытки) и отправка в DLT с заголовками |
| `app/consumer.py` → `on_revoke` | Коммит обработанных оффсетов перед отдачей партиций |
| `sql/init.sql` + `app/sink.py` | Идемпотентная запись по `event_id` и счётчик дублей |
| `app/verify.py` | Три проверки: пропуски seq (с учётом DLT), дубли, нарушения порядка |
| README | Гипотезы, результаты и выводы экспериментов |
