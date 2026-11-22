"""Модель события и генератор событий для одного пода-продюсера."""
import json
import random
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

from .common import now_iso

EVENT_TYPES = ('page_view', 'add_to_cart', 'purchase')


class PoisonEventError(Exception):
    """Ядовитое событие: обработка всегда завершается этой ошибкой."""


@dataclass
class Event:
    event_id: str          # UUID события
    user_id: str           # пользователь, от имени которого произошло событие
    type: str              # page_view | add_to_cart | purchase
    seq: int               # номер события пользователя: 1, 2, 3, ... без пропусков
    produced_at: str       # время генерации (UTC, ISO 8601)
    payload: dict[str, Any] = field(default_factory=dict)  # произвольный JSON

    def to_json(self) -> bytes:
        return json.dumps(asdict(self), ensure_ascii=False).encode()

    @classmethod
    def from_json(cls, raw: bytes) -> 'Event':
        return cls(**json.loads(raw))

    @property
    def is_poison(self) -> bool:
        return bool(self.payload.get('poison'))


class EventGenerator:
    """Генерирует события для своего набора пользователей.

    Каждый user_id принадлежит ровно одному поду-продюсеру: в него входят
    PRODUCER_ID и случайный токен запуска. Поэтому после перезапуска пода
    появляются новые пользователи, а не повторяются seq старых.
    """

    def __init__(self, producer_id: int, users: int, poison_rate: float) -> None:
        run_token = uuid.uuid4().hex[:6]
        self.user_ids = [f'p{producer_id}-{run_token}-u{n:03d}' for n in range(users)]
        self.next_seq = {user_id: 1 for user_id in self.user_ids}
        self.poison_rate = poison_rate

    def next_event(self) -> Event:
        user_id = random.choice(self.user_ids)
        seq = self.next_seq[user_id]
        self.next_seq[user_id] = seq + 1
        event_type = random.choice(EVENT_TYPES)
        payload = self._payload(event_type)
        if random.random() < self.poison_rate:
            payload['poison'] = True
        return Event(event_id=str(uuid.uuid4()), user_id=user_id, type=event_type,
                     seq=seq, produced_at=now_iso(), payload=payload)

    @staticmethod
    def _payload(event_type: str) -> dict[str, Any]:
        if event_type == 'page_view':
            return {'url': f'/product/{random.randint(1, 500)}'}
        if event_type == 'add_to_cart':
            return {'sku': f'SKU-{random.randint(1, 500)}', 'qty': random.randint(1, 3)}
        return {'order_id': str(uuid.uuid4()), 'amount': round(random.uniform(5, 500), 2)}
