"""Sink: запись результатов обработки в Postgres (схема — sql/init.sql)."""
from dataclasses import dataclass

import psycopg

from .events import Event


@dataclass
class ProcessedRecord:
    """То, что консьюмер сохраняет по каждому обработанному событию."""
    event: Event
    consumer_pod: str
    topic: str
    partition: int
    offset: int


class Sink:
    def __init__(self, dsn: str) -> None:
        # autocommit: каждый execute — отдельная транзакция Postgres.
        # Если нужна транзакция из нескольких запросов: with self.conn.transaction(): ...
        self.conn = psycopg.connect(dsn, autocommit=True)

    def write(self, record: ProcessedRecord) -> bool:
        """Сохранить результат обработки.

        Возвращает True, если запись добавлена, и False, если это дубль.
        """
        e = record.event
        cur = self.conn.execute(
            '''INSERT INTO processed_events
                   (event_id, user_id, seq, type, consumer_pod,
                    topic, kafka_partition, kafka_offset, produced_at)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (event_id) DO UPDATE
                   SET deduplicates = processed_events.deduplicates + 1
               RETURNING deduplicates''',
            (e.event_id, e.user_id, e.seq, e.type, record.consumer_pod,
             record.topic, record.partition, record.offset, e.produced_at),
        )

        # rowcount здесь не поможет: и вставка, и UPDATE дают 1. Поэтому RETURNING:
        # 0 — строка только что вставлена, больше 0 — event_id уже был, это дубль.
        return cur.fetchone()[0] == 0

    def close(self) -> None:
        self.conn.close()
