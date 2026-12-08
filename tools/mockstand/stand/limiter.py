"""Лимитер 1 rps на токен: жёсткий интервал между запросами, серия 429 даёт бан (X-Ratelimit-Retry).

Состояние под замком читает и меняет и HTTP-сервер (все запросы), поэтому счётчики
внутри RateLimiter нельзя трогать напрямую — только через check().
"""
from __future__ import annotations

import math
import threading
import time


class RateLimiter:
    def __init__(self, rps: float, ban_after: int = 3, ban_seconds: float = 60.0) -> None:
        self.interval = 1.0 / rps
        self.ban_after = ban_after
        self.ban_seconds = ban_seconds
        self._lock = threading.Lock()
        self._next_allowed = 0.0
        self._consecutive_429 = 0
        self._banned_until = 0.0
        self._allowed = 0
        self._denied = 0

    def check(self) -> tuple[bool, float]:
        """Возвращает (пущено, сколько секунд ждать). Отказ не сдвигает окно: клиент может повторить."""
        now = time.monotonic()
        with self._lock:
            if now < self._banned_until:
                self._consecutive_429 += 1
                self._denied += 1
                return False, self._banned_until - now
            if now < self._next_allowed:
                wait = self._next_allowed - now
                self._consecutive_429 += 1
                self._denied += 1
                if self._consecutive_429 >= self.ban_after:
                    self._banned_until = now + self.ban_seconds
                    wait = self._banned_until - now
                return False, wait
            self._next_allowed = now + self.interval
            self._consecutive_429 = 0
            self._allowed += 1
            return True, 0.0

    def snapshot(self) -> dict:
        with self._lock:
            now = time.monotonic()
            return {
                "rps": round(1.0 / self.interval, 3),
                "allowed": self._allowed,
                "denied": self._denied,
                "consecutive_429": self._consecutive_429,
                "banned_for_s": round(max(0.0, self._banned_until - now), 2),
            }


def retry_header(wait: float) -> str:
    return str(max(1, math.ceil(wait)))
