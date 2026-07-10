"""Payload connectors used between runtime stages."""

from __future__ import annotations

import json
from abc import ABC, abstractmethod
from typing import Any


class Connector(ABC):
    @abstractmethod
    async def transfer(self, payload: Any) -> Any: ...


class InProcessConnector(Connector):
    async def transfer(self, payload: Any) -> Any:
        return payload


class SerializationConnector(Connector):
    """JSON round-trip simulating a process/network serialization boundary."""

    async def transfer(self, payload: Any) -> Any:
        try:
            return json.loads(json.dumps(payload))
        except (TypeError, ValueError) as exc:
            raise TypeError("payload is not JSON serializable") from exc
