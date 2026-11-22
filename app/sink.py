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
        # TODO(студент): дедупликация (часть 3).
        #   Запись должна быть идемпотентной по event_id, а отброшенные дубли
        #   нужно считать отдельным счётчиком. Сейчас повторная доставка
        #   просто добавит вторую строку.
        e = record.event
        self.conn.execute(
            '''INSERT INTO processed_events
                   (event_id, user_id, seq, type, consumer_pod,
                    topic, kafka_partition, kafka_offset, produced_at)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)''',
            (e.event_id, e.user_id, e.seq, e.type, record.consumer_pod,
             record.topic, record.partition, record.offset, e.produced_at),
        )
        return True

    def close(self) -> None:
        self.conn.close()
