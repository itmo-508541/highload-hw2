"""Общие утилиты: JSON-логи, чтение переменных окружения, остановка по сигналу."""
import json
import os
import signal
import threading
from datetime import datetime, timezone


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec='milliseconds')


def say(label: str, **values) -> None:
    """Одна строка JSON-лога (тот же формат, что в seminar-06)."""
    print(json.dumps({'time': now_iso(), 'event': label, **values},
                     ensure_ascii=False, default=str), flush=True)


def env_str(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None:
        raise RuntimeError(f'environment variable {name} is required')
    return value


def env_int(name: str, default: int | None = None) -> int:
    return int(env_str(name, None if default is None else str(default)))


def env_float(name: str, default: float | None = None) -> float:
    return float(env_str(name, None if default is None else str(default)))


class StopFlag:
    """Флаг остановки, который взводится по SIGTERM/SIGINT.

    docker compose stop посылает SIGTERM, а через stop_grace_period — SIGKILL.
    kill -9 (SIGKILL) перехватить нельзя: процесс просто исчезает.
    """

    def __init__(self) -> None:
        self._event = threading.Event()
        signal.signal(signal.SIGTERM, self._handle)
        signal.signal(signal.SIGINT, self._handle)

    def _handle(self, signum, _frame) -> None:
        say('signal.received', signal=signal.Signals(signum).name)
        self._event.set()

    @property
    def stopped(self) -> bool:
        return self._event.is_set()

    def wait(self, seconds: float) -> bool:
        """Подождать seconds или до сигнала; True, если пришёл сигнал."""
        return self._event.wait(seconds)
