import asyncio

import pytest

from tiny_vllm_omni import (
    EventType,
    Graph,
    InProcessConnector,
    Orchestrator,
    Request,
    SerializationConnector,
    Stage,
    StageError,
)


class Append(Stage):
    async def process(self, payload, request):
        if payload == "boom":
            raise ValueError("broken")
        await asyncio.sleep(self.config.get("delay", 0))
        return f"{payload}{self.config.get('suffix', self.name)}"


def test_graph_rejects_cycle_and_unknown_edge():
    with pytest.raises(ValueError, match="unknown"):
        Graph([Append("a")], [("a", "b")])
    with pytest.raises(ValueError, match="acyclic"):
        Graph([Append("a"), Append("b")], [("a", "b"), ("b", "a")])


@pytest.mark.asyncio
@pytest.mark.parametrize("connector", [InProcessConnector(), SerializationConnector()])
async def test_linear_runtime_metrics_and_events(connector):
    graph = Graph([Append("a"), Append("b")], [("a", "b")])
    async with Orchestrator(graph, connector=connector) as runtime:
        result = await runtime.run(Request(payload="x"))
        assert result.outputs == {"b": "xab"}
        assert result.error is None
        assert runtime.metrics["a"].completed == 1
        assert {event.type for event in runtime.events.history} >= {
            EventType.REQUEST_STARTED,
            EventType.STAGE_COMPLETED,
            EventType.REQUEST_COMPLETED,
        }


@pytest.mark.asyncio
async def test_branching_returns_each_leaf():
    graph = Graph(
        [Append("root"), Append("left"), Append("right")],
        [("root", "left"), ("root", "right")],
    )
    async with Orchestrator(graph) as runtime:
        result = await runtime.run(Request(payload="x"))
    assert result.outputs == {"left": "xrootleft", "right": "xrootright"}


@pytest.mark.asyncio
async def test_error_is_structured():
    async with Orchestrator(Graph([Append("a")])) as runtime:
        result = await runtime.run(Request(payload="boom"))
    assert isinstance(result.error, StageError)
    assert result.error.stage == "a"
    assert "broken" in result.error.message


@pytest.mark.asyncio
async def test_cancellation_emits_event():
    stage = Append("slow", config={"delay": 1})
    async with Orchestrator(Graph([stage])) as runtime:
        task = asyncio.create_task(runtime.run(Request(payload="x")))
        await asyncio.sleep(0.02)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0)
        assert runtime.events.history[-1].type is EventType.REQUEST_CANCELLED
        for _ in range(10):
            if runtime.metrics["slow"].active == 0:
                break
            await asyncio.sleep(0)
        assert runtime.metrics["slow"].active == 0


@pytest.mark.asyncio
async def test_cancellation_before_dequeue_skips_work():
    stage = Append("slow", config={"delay": 1})
    async with Orchestrator(Graph([stage])) as runtime:
        first = asyncio.create_task(runtime.run(Request(payload="first")))
        await asyncio.sleep(0.01)
        queued = asyncio.create_task(runtime.run(Request(payload="queued")))
        await asyncio.sleep(0.01)
        queued.cancel()
        with pytest.raises(asyncio.CancelledError):
            await queued
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        for _ in range(100):
            if runtime.metrics["slow"].active == 0 and runtime.metrics["slow"].queued == 0:
                break
            await asyncio.sleep(0.001)
        assert runtime.metrics["slow"].active == 0
        assert runtime.metrics["slow"].queued == 0
        assert runtime.metrics["slow"].completed == 0


@pytest.mark.asyncio
async def test_cancellation_stops_all_running_branches():
    graph = Graph(
        [
            Append("root"),
            Append("left", config={"delay": 1}),
            Append("right", config={"delay": 1}),
        ],
        [("root", "left"), ("root", "right")],
    )
    async with Orchestrator(graph) as runtime:
        task = asyncio.create_task(runtime.run(Request(payload="x")))
        for _ in range(100):
            if runtime.metrics["left"].active and runtime.metrics["right"].active:
                break
            await asyncio.sleep(0.001)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        for _ in range(100):
            if runtime.metrics["left"].active == runtime.metrics["right"].active == 0:
                break
            await asyncio.sleep(0.001)
        assert runtime.metrics["left"].active == 0
        assert runtime.metrics["right"].active == 0


def test_replicas_must_be_positive():
    with pytest.raises(ValueError, match="replicas"):
        Append("bad", replicas=0)


@pytest.mark.asyncio
async def test_failure_cancels_sibling_branch():
    class Fail(Stage):
        async def process(self, payload, request):
            raise ValueError("branch failed")

    graph = Graph(
        [Fail("fail"), Append("slow", config={"delay": 1})],
    )
    runtime = Orchestrator(graph)
    await runtime.start()
    result = await runtime.run(Request(payload="x"))
    assert result.error is not None
    for _ in range(100):
        if runtime.metrics["slow"].active == 0:
            break
        await asyncio.sleep(0.001)
    assert runtime.metrics["slow"].active == 0
    await runtime.close()


@pytest.mark.asyncio
async def test_stage_self_cancellation_does_not_kill_worker():
    class SelfCancel(Stage):
        calls = 0

        async def process(self, payload, request):
            self.calls += 1
            if self.calls == 1:
                raise asyncio.CancelledError
            return payload

    stage = SelfCancel("stage")
    async with Orchestrator(Graph([stage])) as runtime:
        first = await runtime.run(Request(payload="first"))
        second = await runtime.run(Request(payload="second"))
    assert first.error is not None
    assert second.outputs == {"stage": "second"}


@pytest.mark.asyncio
async def test_shutdown_resolves_active_and_queued_requests():
    runtime = Orchestrator(Graph([Append("slow", config={"delay": 1})]))
    await runtime.start()
    active = asyncio.create_task(runtime.run(Request(payload="active")))
    queued = asyncio.create_task(runtime.run(Request(payload="queued")))
    await asyncio.sleep(0.01)
    await runtime.close()
    results = await asyncio.gather(active, queued, return_exceptions=True)
    assert all(isinstance(result, asyncio.CancelledError) for result in results)
    assert runtime.metrics["slow"].active == 0
    assert runtime.metrics["slow"].queued == 0


@pytest.mark.asyncio
async def test_subscriber_failure_is_isolated():
    runtime = Orchestrator(Graph([Append("a")]))
    runtime.events.subscribe(lambda event: 1 / 0)
    async with runtime:
        result = await runtime.run(Request(payload="x"))
    assert result.outputs == {"a": "xa"}
