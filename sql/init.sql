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
    written_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    deduplicates    INTEGER     NOT NULL DEFAULT 0   -- сколько повторных доставок этого event_id отброшено
);

CREATE INDEX IF NOT EXISTS processed_events_user_seq ON processed_events (user_id, seq);

CREATE UNIQUE INDEX IF NOT EXISTS processed_events_event_id ON processed_events (event_id);
