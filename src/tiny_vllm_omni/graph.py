"""Validated directed acyclic stage graph."""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Iterable

from .stage import Stage


class Graph:
    def __init__(self, stages: Iterable[Stage], edges: Iterable[tuple[str, str]] = ()) -> None:
        stage_list = list(stages)
        self.stages = {stage.name: stage for stage in stage_list}
        if len(self.stages) != len(stage_list):
            raise ValueError("stage names must be unique")
        if not self.stages:
            raise ValueError("graph requires at least one stage")
        self.edges = tuple(tuple(edge) for edge in edges)
        self.children: dict[str, list[str]] = defaultdict(list)
        self.parents: dict[str, list[str]] = defaultdict(list)
        for source, target in self.edges:
            if source not in self.stages or target not in self.stages:
                raise ValueError(f"edge references unknown stage: {source!r} -> {target!r}")
            self.children[source].append(target)
            self.parents[target].append(source)
        if any(len(parents) > 1 for parents in self.parents.values()):
            raise ValueError("fan-in is not supported")
        self.order = self._topological_order()
        self.roots = tuple(name for name in self.order if not self.parents[name])
        self.leaves = tuple(name for name in self.order if not self.children[name])

    def _topological_order(self) -> tuple[str, ...]:
        indegree = {name: len(self.parents[name]) for name in self.stages}
        ready = deque(name for name in self.stages if indegree[name] == 0)
        order: list[str] = []
        while ready:
            name = ready.popleft()
            order.append(name)
            for child in self.children[name]:
                indegree[child] -= 1
                if indegree[child] == 0:
                    ready.append(child)
        if len(order) != len(self.stages):
            raise ValueError("graph must be acyclic")
        return tuple(order)
