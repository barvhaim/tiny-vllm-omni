"""Typed public models for the tiny runtime."""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any


@dataclass(slots=True)
class Request:
    payload: Any
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    seed: int = 0
    max_steps: int = 8
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class StageError:
    stage: str
    kind: str
    message: str


@dataclass(slots=True)
class Output:
    request_id: str
    outputs: dict[str, Any] = field(default_factory=dict)
    error: StageError | None = None
    elapsed_s: float = 0.0


class EventType(StrEnum):
    REQUEST_STARTED = "request_started"
    STAGE_QUEUED = "stage_queued"
    STAGE_STARTED = "stage_started"
    STAGE_COMPLETED = "stage_completed"
    STAGE_FAILED = "stage_failed"
    REQUEST_COMPLETED = "request_completed"
    REQUEST_CANCELLED = "request_cancelled"


@dataclass(slots=True)
class Event:
    type: EventType
    request_id: str
    stage: str | None = None
    timestamp: float = field(default_factory=time.monotonic)
    detail: str | None = None


@dataclass(slots=True)
class StageMetrics:
    queued: int = 0
    active: int = 0
    completed: int = 0
    failed: int = 0
    cancelled: int = 0
    total_wait_s: float = 0.0
    total_service_s: float = 0.0

    @property
    def average_wait_s(self) -> float:
        count = self.completed + self.failed + self.cancelled
        return self.total_wait_s / count if count else 0.0

    @property
    def average_service_s(self) -> float:
        count = self.completed + self.failed + self.cancelled
        return self.total_service_s / count if count else 0.0
