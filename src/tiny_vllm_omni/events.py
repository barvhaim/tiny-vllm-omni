"""Small synchronous event bus suitable for dashboards and tests."""

from __future__ import annotations

import contextlib
from collections.abc import Callable

from .models import Event


class EventBus:
    def __init__(self) -> None:
        self.history: list[Event] = []
        self._subscribers: list[Callable[[Event], None]] = []

    def subscribe(self, callback: Callable[[Event], None]) -> Callable[[], None]:
        self._subscribers.append(callback)

        def unsubscribe() -> None:
            if callback in self._subscribers:
                self._subscribers.remove(callback)

        return unsubscribe

    def emit(self, event: Event) -> None:
        self.history.append(event)
        for callback in tuple(self._subscribers):
            # Observability must never alter request execution.
            with contextlib.suppress(Exception):
                callback(event)
