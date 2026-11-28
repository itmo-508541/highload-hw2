"""CLI verify: проверяет содержимое sink и топика events.dlt (часть 4)."""
import json
import os
import subprocess
import uuid
from collections import defaultdict
from dataclasses import dataclass, field

import psycopg
from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

from .common import env_str


@dataclass
class SinkRow:
    write_id: int          # порядок записи в sink
    event_id: str
    user_id: str
    seq: int
    consumer_pod: str
    partition: int
    offset: int


@dataclass
class DltRecord:
    event: dict | None                 # исходное событие (если удалось разобрать JSON)
    headers: dict[str, str] = field(default_factory=dict)
    partition: int = -1
    offset: int = -1


# --- загрузка данных ---------------------------------------------------------------

def load_sink(dsn: str) -> list[SinkRow]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            '''SELECT write_id, event_id::text, user_id, seq, consumer_pod,
                      kafka_partition, kafka_offset
               FROM processed_events ORDER BY write_id''').fetchall()
    return [SinkRow(*row) for row in rows]


def load_dlt(bootstrap: str, topic: str) -> list[DltRecord]:
    """Прочитать топик целиком, от начала до текущего конца каждой партиции.

    Используется assign() без коммита оффсетов, поэтому verify не влияет
    на consumer group events-processor и может запускаться сколько угодно раз.
    """
    consumer = Consumer({'bootstrap.servers': bootstrap,
                         'group.id': f'verify-{uuid.uuid4().hex[:8]}',
                         'enable.auto.commit': False, 'log_level': 0})
    try:
        metadata = consumer.list_topics(topic, timeout=10).topics[topic]
        if metadata.error:
            raise RuntimeError(f'topic {topic}: {metadata.error}')
        ends = {}
        for p in metadata.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            if high > low:
                ends[p] = high
        consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in ends])
        records: list[DltRecord] = []
        while ends:
            msg = consumer.poll(5.0)
            if msg is None:
                raise TimeoutError(f'{topic}: not all records read, remaining {ends}')
            if msg.error():
                raise RuntimeError(msg.error())
            try:
                event = json.loads(msg.value())
            except (TypeError, ValueError):
                event = None
            headers = {k: (v.decode(errors='replace') if v is not None else None)
                       for k, v in (msg.headers() or [])}
            records.append(DltRecord(event, headers, msg.partition(), msg.offset()))
            if msg.offset() + 1 >= ends.get(msg.partition(), 0):
                ends.pop(msg.partition(), None)
        return records
    finally:
        consumer.close()


# --- проверки ----------------------------------------------------------------------

def check_gaps(rows: list[SinkRow], dlt: list[DltRecord]) -> int:
    """Для каждого user_id в seq нет пропусков.

    Событие с seq, отсутствующим в sink, не считается потерянным, если оно есть в DLT.
    Вернуть число потерянных событий.
    """
    # Множество, а не счётчик: событие, попавшее в DLT дважды (kill -9 между отправкой в DLT и коммитом), должно учитываться один раз.
    seen: dict[str, set[int]] = defaultdict(set)
    for row in rows:
        seen[row.user_id].add(row.seq)

    # не json
    unparsed = 0
    for record in dlt:
        if record.event is None:
            unparsed += 1
            continue
        seen[record.event['user_id']].add(record.event['seq'])
    if unparsed:
        print(f'  warning: {unparsed} DLT records are not JSON, skipped')

    # потерянные
    lost = 0
    for seqs in seen.values():
        lost += max(seqs) - len(seqs)

    return lost


def count_deduplicated(dsn: str) -> int:
    """Сколько повторных доставок было отброшено дедупликацией."""
    with psycopg.connect(dsn) as conn:
        return conn.execute('SELECT COALESCE(SUM(deduplicates), 0) FROM processed_events').fetchone()[0]


def count_order_violations(rows: list[SinkRow]) -> int:
    """Сколько раз для одного user_id событие с меньшим seq было записано
    в sink позже события с большим seq. rows отсортированы по write_id.
    """
    # считаем seq одного user_id с номером меньшим, чем уже было записано.
    max_seq: dict[str, int] = {}
    violations = 0
    for row in rows:
        if row.seq < max_seq.get(row.user_id, 0):
            violations += 1
        else:
            max_seq[row.user_id] = row.seq

    return violations


# --- вывод -------------------------------------------------------------------------

def header_line() -> str:
    """Первая строка вывода: GitHub-логин и текущее время (по ним проверяют скриншоты)."""
    login = os.environ.get('GITHUB_LOGIN', '<GITHUB_LOGIN not set>')
    date = subprocess.run(['date'], capture_output=True, text=True).stdout.strip()
    return f'{login} {date}'


def show(name: str, value) -> None:
    print(f'{name:<34} {"НЕ РЕАЛИЗОВАНО" if value is None else value}')


def run() -> None:
    print(header_line(), flush=True)
    dsn = env_str('DATABASE_URL')
    rows = load_sink(dsn)
    dlt = load_dlt(env_str('KAFKA_BOOTSTRAP'), env_str('DLT_TOPIC', 'events.dlt'))

    by_pod: dict[str, int] = defaultdict(int)
    for row in rows:
        by_pod[row.consumer_pod] += 1
    print(f'sink rows: {len(rows)}, users: {len({r.user_id for r in rows})}, '
          f'by pod: {dict(sorted(by_pod.items()))}; dlt records: {len(dlt)}')

    show('lost events (seq gaps)', check_gaps(rows, dlt))
    show('deduplicated redeliveries', count_deduplicated(dsn))
    show('order violations', count_order_violations(rows))
