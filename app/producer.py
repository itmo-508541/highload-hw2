"""Под-продюсер: генерирует события с заданной скоростью и пишет их в топик events."""
import time

from confluent_kafka import KafkaError, Message, Producer

from .common import StopFlag, env_float, env_int, env_str, say
from .events import Event, EventGenerator

STATS_EVERY_SEC = 5.0


class Stats:
    def __init__(self) -> None:
        self.produced = 0     # отдано в produce() (лежит в буфере клиента или уже отправлено)
        self.delivered = 0    # подтверждено брокером
        self.failed = 0       # окончательная ошибка доставки


def producer_config(bootstrap: str, client_id: str) -> dict:
    return {
        'bootstrap.servers': bootstrap,
        'client.id': client_id,
        # сообщение дойдёт до всех реплик из ISR.
        # платим временем ожидания подтверждения от всех реплик.
        'acks': 'all',
        # брокер не принимает пачки "из будущего", если предыдущая ещё не пришла.
        # отбрасывает повторно присланные пачки.
        # платим задержкой на стороне брокера, если предыдущая пачка ещё не принята.
        'enable.idempotence': True,
        # срок, после которого сообщение признаётся недоставленным.
        # чем меньше таймаут, тем меньше памяти нужно на хранение сообщений у продьюсера.
        # чем меньше таймаут, тем меньше сообщений перед восстановлением брокера будет доставлено.
        # нет правильного значения, нужно подбирать под конкретную нагрузку и брокеры. оставлю по умолчанию.
        # 'delivery.timeout.ms': 30000,
    }


def message_key(event: Event, key_mode: str) -> bytes | None:
    """Ключ сообщения: от него зависит, в какую партицию попадёт событие."""
    # При KEY_MODE="user_id" события одного пользователя должны попадать в одну партицию,
    # чтобы их можно было обрабатывать в порядке seq. При KEY_MODE="none" ключа нет,
    # и события могут попасть в разные партиции, поэтому порядок seq нарушается.
    return bytes(event.user_id, 'utf-8') if key_mode == 'user_id' else None


def make_delivery_callback(stats: Stats):
    def on_delivery(err: KafkaError | None, msg: Message) -> None:
        # Вызывается из producer.poll()/flush() для каждого сообщения.
        if err is None:
            stats.delivered += 1
            return
        stats.failed += 1

        # `err.code()`, `err.name()`, `str(err)`, `err.retriable()`
        # `msg.topic()`, `msg.partition()`, `msg.key()`, `msg.value()`
        event = Event.from_json(msg.value())
        say(
            'producer.delivery_failed',
            code=err.code(), error=err.name(),
            event_id=event.event_id, user_id=event.user_id, seq=event.seq, 
            partition=msg.partition(), topic=msg.topic(), 
        )
    return on_delivery


def produce_with_backpressure(producer: Producer, stop: StopFlag, topic: str, event: Event,
                              key: bytes | None, on_delivery) -> bool:
    """produce(), который ждёт, пока в локальной очереди клиента появится место.

    Очередь переполняется, например, когда брокеры недоступны. Возвращает False,
    если пришёл сигнал остановки раньше, чем событие удалось поставить в очередь.
    """
    while True:
        try:
            producer.produce(topic, key=key, value=event.to_json(), on_delivery=on_delivery)
            return True
        except BufferError:
            say('producer.queue_full', in_queue=len(producer))
            producer.poll(0.5)
            if stop.stopped:
                return False


def run() -> None:
    stop = StopFlag()
    bootstrap = env_str('KAFKA_BOOTSTRAP')
    topic = env_str('EVENTS_TOPIC', 'events')
    key_mode = env_str('KEY_MODE', 'user_id')
    if key_mode not in ('user_id', 'none'):
        raise ValueError(f'KEY_MODE must be user_id or none, got {key_mode!r}')
    rate = env_float('EVENTS_PER_SEC', 10)
    generator = EventGenerator(producer_id=env_int('PRODUCER_ID'),
                               users=env_int('USERS_PER_PRODUCER', 20),
                               poison_rate=env_float('POISON_RATE', 0.02))

    stats = Stats()
    producer = Producer(producer_config(bootstrap, f'producer-{env_int("PRODUCER_ID")}'))
    on_delivery = make_delivery_callback(stats)
    say('producer.started', topic=topic, key_mode=key_mode, events_per_sec=rate,
        users=generator.user_ids[:3] + ['...'])

    interval = 1.0 / rate
    next_stats = time.monotonic() + STATS_EVERY_SEC
    while not stop.stopped:
        event = generator.next_event()
        if not produce_with_backpressure(producer, stop, topic, event,
                                         message_key(event, key_mode), on_delivery):
            break
        stats.produced += 1
        producer.poll(0)  # обслужить колбэки доставки, не блокируясь

        if time.monotonic() >= next_stats:
            say('producer.stats', produced=stats.produced, delivered=stats.delivered,
                failed=stats.failed, in_queue=len(producer))
            next_stats = time.monotonic() + STATS_EVERY_SEC
        stop.wait(interval)

    producer.flush(20)

    say('producer.stopped', produced=stats.produced, delivered=stats.delivered,
        failed=stats.failed, in_queue=len(producer))
