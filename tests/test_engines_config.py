import pytest

from tiny_vllm_omni import Graph, Orchestrator, Request
from tiny_vllm_omni.config import load_graph
from tiny_vllm_omni.engines import AutoregressiveStage, CodecVocoderStage, DiffusionStage


@pytest.mark.asyncio
async def test_engines_pipeline():
    graph = Graph(
        [
            AutoregressiveStage("thinker"),
            AutoregressiveStage("talker"),
            CodecVocoderStage("vocoder"),
        ],
        [("thinker", "talker"), ("talker", "vocoder")],
    )
    async with Orchestrator(graph) as runtime:
        result = await runtime.run(Request(payload="hello", max_steps=3))
    assert result.outputs["vocoder"]["format"] == "toy-pcm"
    assert result.outputs["vocoder"]["samples"]


@pytest.mark.asyncio
async def test_diffusion_is_deterministic():
    stage = DiffusionStage("image", config={"width": 4, "height": 3, "steps": 2})
    graph = Graph([stage])
    async with Orchestrator(graph) as runtime:
        one = await runtime.run(Request(payload="cat", seed=7))
        two = await runtime.run(Request(payload="cat", seed=7))
    assert one.outputs == two.outputs
    assert len(one.outputs["image"]) == 3


def test_yaml_config(tmp_path):
    path = tmp_path / "pipeline.yaml"
    path.write_text(
        """stages:
  - name: write
    engine: ar
    replicas: 2
  - name: audio
    engine: codec
edges:
  - [write, audio]
"""
    )
    graph = load_graph(path)
    assert graph.stages["write"].replicas == 2
    assert graph.leaves == ("audio",)
