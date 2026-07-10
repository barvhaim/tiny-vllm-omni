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


def test_replicas_must_be_positive():
    with pytest.raises(ValueError, match="replicas"):
        Append("bad", replicas=0)
