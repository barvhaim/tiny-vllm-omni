"""YAML pipeline configuration."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from .engines import AutoregressiveStage, CodecVocoderStage, DiffusionStage
from .graph import Graph

ENGINES = {"ar": AutoregressiveStage, "diffusion": DiffusionStage, "codec": CodecVocoderStage}


def load_graph(path: str | Path) -> Graph:
    with Path(path).open(encoding="utf-8") as stream:
        raw: Any = yaml.safe_load(stream)
    if not isinstance(raw, dict) or not isinstance(raw.get("stages"), list):
        raise ValueError("config must contain a stages list")
    stages = []
    for item in raw["stages"]:
        if not isinstance(item, dict) or "name" not in item or "engine" not in item:
            raise ValueError("each stage needs name and engine")
        engine = item["engine"]
        if engine not in ENGINES:
            raise ValueError(f"unknown engine: {engine}")
        stages.append(
            ENGINES[engine](
                str(item["name"]),
                replicas=int(item.get("replicas", 1)),
                config=dict(item.get("config", {})),
            )
        )
    edges = raw.get("edges", [])
    if not isinstance(edges, list):
        raise ValueError("edges must be a list")
    return Graph(stages, [tuple(edge) for edge in edges])
