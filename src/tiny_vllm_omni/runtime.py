"""Asyncio orchestrator with one queue and configurable workers per stage."""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Any

from .connectors import Connector, InProcessConnector
from .events import EventBus
from .graph import Graph
from .models import Event, EventType, Output, Request, StageError, StageMetrics
from .stage import WorkItem


class Orchestrator:
    def __init__(
        self, graph: Graph, connector: Connector | None = None, events: EventBus | None = None
    ) -> None:
        self.graph = graph
        self.connector = connector or InProcessConnector()
        self.events = events or EventBus()
        self.metrics = {name: StageMetrics() for name in graph.stages}
        self.queues = {name: asyncio.Queue[WorkItem]() for name in graph.stages}
        self._workers: list[asyncio.Task[None]] = []
        self._request_cancellations: dict[str, asyncio.Event] = {}
        self._started = False

    async def __aenter__(self) -> Orchestrator:
        await self.start()
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()

    async def start(self) -> None:
        if self._started:
            return
        self._started = True
        for name, stage in self.graph.stages.items():
            for replica in range(stage.replicas):
                self._workers.append(
                    asyncio.create_task(self._worker(name), name=f"{name}-worker-{replica}")
                )

    async def close(self) -> None:
        for worker in self._workers:
            worker.cancel()
        for worker in self._workers:
            with contextlib.suppress(asyncio.CancelledError):
                await worker
        self._workers.clear()
        self._started = False

    async def _worker(self, name: str) -> None:
        queue = self.queues[name]
        stage = self.graph.stages[name]
        metric = self.metrics[name]
        while True:
            item = await queue.get()
            metric.queued -= 1
            if item.future.cancelled() or item.cancelled.is_set():
                if not item.future.done():
                    item.future.cancel()
                queue.task_done()
                continue
            started = time.monotonic()
            metric.total_wait_s += started - item.enqueued_at
            metric.active += 1
            self.events.emit(Event(EventType.STAGE_STARTED, item.request.id, name))
            try:
                process_task = asyncio.create_task(stage.process(item.payload, item.request))
                cancel_task = asyncio.create_task(item.cancelled.wait())
                done, _ = await asyncio.wait(
                    {process_task, cancel_task}, return_when=asyncio.FIRST_COMPLETED
                )
                if cancel_task in done:
                    process_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await process_task
                    if not item.future.done():
                        item.future.cancel()
                    continue
                cancel_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await cancel_task
                result = await process_task
            except asyncio.CancelledError:
                if not item.future.done():
                    item.future.cancel()
                raise
            except Exception as exc:  # stage boundaries intentionally normalize user exceptions
                metric.failed += 1
                self.events.emit(
                    Event(EventType.STAGE_FAILED, item.request.id, name, detail=str(exc))
                )
                if not item.future.done():
                    item.future.set_exception(exc)
            else:
                metric.completed += 1
                self.events.emit(Event(EventType.STAGE_COMPLETED, item.request.id, name))
                if not item.future.done():
                    item.future.set_result(result)
            finally:
                metric.active -= 1
                metric.total_service_s += time.monotonic() - started
                queue.task_done()

    async def _submit(
        self, name: str, request: Request, payload: Any, cancelled: asyncio.Event
    ) -> Any:
        loop = asyncio.get_running_loop()
        future: asyncio.Future[Any] = loop.create_future()
        metric = self.metrics[name]
        metric.queued += 1
        self.events.emit(Event(EventType.STAGE_QUEUED, request.id, name))
        await self.queues[name].put(WorkItem(request, payload, future, time.monotonic(), cancelled))
        return await future

    async def _walk(
        self, name: str, request: Request, payload: Any, cancelled: asyncio.Event
    ) -> dict[str, Any]:
        result = await self._submit(name, request, payload, cancelled)
        children = self.graph.children[name]
        if not children:
            return {name: result}
        transferred = [await self.connector.transfer(result) for _ in children]
        branches = await asyncio.gather(
            *(
                self._walk(child, request, payload, cancelled)
                for child, payload in zip(children, transferred, strict=True)
            )
        )
        return {key: value for branch in branches for key, value in branch.items()}

    async def run(self, request: Request) -> Output:
        if not self._started:
            await self.start()
        began = time.monotonic()
        cancelled = asyncio.Event()
        self._request_cancellations[request.id] = cancelled
        self.events.emit(Event(EventType.REQUEST_STARTED, request.id))
        try:
            branches = await asyncio.gather(
                *(
                    self._walk(root, request, request.payload, cancelled)
                    for root in self.graph.roots
                )
            )
            outputs = {key: value for branch in branches for key, value in branch.items()}
        except asyncio.CancelledError:
            cancelled.set()
            self.events.emit(Event(EventType.REQUEST_CANCELLED, request.id))
            self._request_cancellations.pop(request.id, None)
            raise
        except Exception as exc:
            stage = next(
                (
                    event.stage
                    for event in reversed(self.events.history)
                    if event.request_id == request.id and event.type is EventType.STAGE_FAILED
                ),
                "connector",
            )
            output = Output(
                request.id,
                error=StageError(stage or "unknown", type(exc).__name__, str(exc)),
                elapsed_s=time.monotonic() - began,
            )
            self._request_cancellations.pop(request.id, None)
            return output
        self.events.emit(Event(EventType.REQUEST_COMPLETED, request.id))
        self._request_cancellations.pop(request.id, None)
        return Output(request.id, outputs=outputs, elapsed_s=time.monotonic() - began)
