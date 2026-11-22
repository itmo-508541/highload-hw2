-- Sink: результаты обработки событий консьюмерами.
-- Скрипт выполняется Postgres один раз, при первом создании volume pg-data.
-- После изменения файла пересоздайте volume: ./hw.sh reset

CREATE TABLE IF NOT EXISTS processed_events (
    write_id        BIGSERIAL PRIMARY KEY,           -- порядок записи в sink (нужен verify)
    event_id        UUID        NOT NULL,
    user_id         TEXT        NOT NULL,
    seq             INTEGER     NOT NULL,
    type            TEXT        NOT NULL,
    consumer_pod    TEXT        NOT NULL,            -- какой под обработал событие
    topic           TEXT        NOT NULL,
    kafka_partition INTEGER     NOT NULL,
    kafka_offset    BIGINT      NOT NULL,
    produced_at     TIMESTAMPTZ NOT NULL,
    written_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS processed_events_user_seq ON processed_events (user_id, seq);

-- TODO(студент): дедупликация.
--   Запись должна быть идемпотентной по event_id, а число отброшенных дублей
--   (попыток записать уже существующий event_id) нужно считать отдельным счётчиком.
--   Решите, какое ограничение добавить в схему и где хранить счётчик.
