"""Под-консьюмер группы events-processor: читает events, «обрабатывает» и пишет в sink."""
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, TopicPartition, Producer

from .common import StopFlag, env_int, env_str, say
from .events import Event, PoisonEventError
from .producer import producer_config, make_delivery_callback, Stats
from .sink import ProcessedRecord, Sink

STATS_EVERY_SEC = 5.0


def consumer_config(bootstrap: str, group_id: str, pod_name: str) -> dict:
    return {
        'bootstrap.servers': bootstrap,
        'group.id': group_id,
        'client.id': pod_name,
        # Те же таймауты, что в seminar-06: падение пода группа заметит примерно через 6 с
        'session.timeout.ms': 6000,
        'heartbeat.interval.ms': 2000,
        # Нужно делать коммит только после успешной записи в sink, чтобы при падении не потерять часть событий
        'enable.auto.commit': False,
        # Нужно чтобы получить и обработать все события, которые были в топике до старта, а с latest мы бы не получили "исторические данные"
        'auto.offset.reset': 'earliest',
        'enable.auto.offset.store': False,  # мы сами будем хранить оффсеты после записи в sink
    }


def process(event: Event, delay_ms: int) -> None:
    """Эмуляция работы: ждём PROCESSING_DELAY_MS; ядовитое событие всегда падает."""
    time.sleep(delay_ms / 1000)
    if event.is_poison:
        raise PoisonEventError(f'poison event {event.event_id}')


class EventsProcessor:
    def __init__(self) -> None:
        self.stop = StopFlag()
        self.pod_name = env_str('POD_NAME')
        self.topic = env_str('EVENTS_TOPIC', 'events')
        self.dlt_topic = env_str('DLT_TOPIC', 'events.dlt')
        self.delay_ms = env_int('PROCESSING_DELAY_MS', 50)
        self.max_attempts = env_int('MAX_ATTEMPTS', 3)
        bootstrap = env_str('KAFKA_BOOTSTRAP')

        config = consumer_config(bootstrap, env_str('GROUP_ID'), self.pod_name)
        config['on_commit'] = self.on_commit

        self.consumer = Consumer(config)
        self.sink = Sink(env_str('DATABASE_URL'))
        self.dlt_producer = Producer(producer_config(bootstrap, f'{self.pod_name}-dlt'))
        # Наблюдаемость: первое сообщение каждой партиции после назначения
        # показывает, с какого оффсета возобновилась обработка.
        self.first_after_assign: set[int] = set()
        self.processed = 0
        self.duplicates = 0
        self.dlt_sent = 0
        self.last_offsets: dict[int, int] = {}

    # --- ребаланс --------------------------------------------------------------
    def on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        ids = [p.partition for p in partitions]
        self.first_after_assign = set(ids)
        committed = consumer.committed(partitions, timeout=10)
        say('rebalance.assigned', pod=self.pod_name, partitions=ids,
            committed={p.partition: p.offset for p in committed})

    def on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        try:
            self.consumer.commit(asynchronous=False) # синхронный коммит, чтобы не потерять обработанные оффсеты
        except KafkaException as err:
            if err.args[0].code() != KafkaError._NO_OFFSET: # _NO_OFFSET не ошибка, это потому что нечего коммитить
                say('consumer.commit_failed', pod=self.pod_name, error=str(err),
                    offsets={p.partition: p.offset for p in partitions})
        finally:
            say('rebalance.revoked', pod=self.pod_name, partitions=[p.partition for p in partitions])

    def on_lost(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        # Партиции отобраны без нормального ребаланса (например, сессия истекла).
        # - commit не делаем потому что сессия уже потеряна
        say('rebalance.lost', pod=self.pod_name, partitions=[p.partition for p in partitions])

    # --- результат коммита ------------------------------------------------------
    def on_commit(self, err: KafkaError | None, partitions: list[TopicPartition]) -> None:
        if err is None and not any(p.error for p in partitions):
            return # успешный коммит, ничего не логируем?

        say('consumer.commit_failed', pod=self.pod_name,
            error=str(err) if err is not None else None,
            offsets={p.partition: p.offset for p in partitions},
            partition_errors={p.partition: str(p.error) for p in partitions if p.error})

    # --- обработка одного сообщения ----------------------------------------------
    def handle(self, msg: Message) -> None:
        event = Event.from_json(msg.value())
        if msg.partition() in self.first_after_assign:
            self.first_after_assign.discard(msg.partition())
            say('consumer.resumed', pod=self.pod_name, partition=msg.partition(),
                offset=msg.offset(), user_id=event.user_id, seq=event.seq)

        attempts = self.max_attempts
        last_error: Exception | None = None
        while attempts > 0:
            try:
                process(event, self.delay_ms)
            except PoisonEventError as err:
                last_error = err
                attempts -= 1
                say('consumer.attempt_failed', pod=self.pod_name, event_id=event.event_id,
                    partition=msg.partition(), offset=msg.offset(),
                    attempt=self.max_attempts - attempts, error=str(err))
                continue

            # валидные события, падающие внутри sink.write не должны попадать в DLT
            inserted = self.sink.write(ProcessedRecord(event=event, consumer_pod=self.pod_name,
                                                       topic=msg.topic(), partition=msg.partition(),
                                                       offset=msg.offset()))
            if not inserted:
                self.duplicates += 1

            self.consumer.store_offsets(message=msg)
            self.consumer.commit()

            self.processed += 1
            self.last_offsets[msg.partition()] = msg.offset()
            break

        if attempts == 0:
            self.send_to_dlt(msg, event, last_error)  # при неудаче бросает исключение, коммита не будет

            self.consumer.store_offsets(message=msg)
            self.consumer.commit()

            self.dlt_sent += 1
            self.last_offsets[msg.partition()] = msg.offset()

    def send_to_dlt(self, msg: Message, event: Event, error: Exception) -> None:
        """Отправить событие в DLT и дождаться подтверждения брокера."""

        # Значения заголовков — только строки или байты, числа переводим в строку.
        headers = {
            'error': f'{type(error).__name__}: {error}',
            'original.topic': msg.topic(),
            'original.partition': str(msg.partition()),
            'original.offset': str(msg.offset()),
            'attempts': str(self.max_attempts),
            'consumer.pod': self.pod_name,
        }
        stats = Stats()
        self.dlt_producer.produce(self.dlt_topic, key=msg.key(), value=msg.value(),
                                  headers=headers, on_delivery=make_delivery_callback(stats))
        self.dlt_producer.flush(5)

        if stats.delivered != 1:
            say('consumer.dlt_failed', pod=self.pod_name, event_id=event.event_id,
                partition=msg.partition(), offset=msg.offset(), failed=stats.failed)

            raise Exception(f'Event {event.event_id} was not delivered to DLT')

        say('consumer.dlt', pod=self.pod_name, event_id=event.event_id,
            user_id=event.user_id, seq=event.seq,
            partition=msg.partition(), offset=msg.offset(), error=headers['error'])

    # --- главный цикл ------------------------------------------------------------
    def run(self) -> None:
        self.consumer.subscribe([self.topic], on_assign=self.on_assign,
                                on_revoke=self.on_revoke, on_lost=self.on_lost)
        say('consumer.started', pod=self.pod_name, topic=self.topic,
            processing_delay_ms=self.delay_ms)
        next_stats = time.monotonic() + STATS_EVERY_SEC
        try:
            while not self.stop.stopped:
                msg = self.consumer.poll(1.0)
                if msg is not None:
                    if msg.error():
                        say('consumer.error', pod=self.pod_name, error=str(msg.error()))
                    else:
                        self.handle(msg)
                if time.monotonic() >= next_stats:
                    say('consumer.stats', pod=self.pod_name, processed=self.processed,
                        duplicates=self.duplicates, dlt=self.dlt_sent, last_offsets=self.last_offsets)
                    next_stats = time.monotonic() + STATS_EVERY_SEC
        finally:
            # close() выходит из группы штатно: остальные поды получают партиции сразу,
            # не дожидаясь session.timeout.ms (в отличие от kill -9).
            say('consumer.stopping', pod=self.pod_name, processed=self.processed, dlt=self.dlt_sent)
            self.consumer.close()
            self.sink.close()


def run() -> None:
    EventsProcessor().run()
