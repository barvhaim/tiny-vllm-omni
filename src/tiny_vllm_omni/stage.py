"""Stage abstraction and queue work item."""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

from .models import Request


class Stage(ABC):
    def __init__(self, name: str, replicas: int = 1, config: dict[str, Any] | None = None) -> None:
        if not name:
            raise ValueError("stage name must not be empty")
        if replicas < 1:
            raise ValueError("replicas must be positive")
        self.name = name
        self.replicas = replicas
        self.config = config or {}

    @abstractmethod
    async def process(self, payload: Any, request: Request) -> Any:
        """Transform one payload. Implementations should cooperate with cancellation."""


@dataclass(slots=True)
class WorkItem:
    request: Request
    payload: Any
    future: Any
    enqueued_at: float
    cancelled: asyncio.Event
