"""Rich renderables for observing stage queues and timing."""

from __future__ import annotations

from rich.table import Table

from .runtime import Orchestrator


def metrics_table(runtime: Orchestrator) -> Table:
    table = Table(title="Tiny vLLM-Omni")
    for column in (
        "Stage",
        "Replicas",
        "Queued",
        "Active",
        "Done",
        "Failed",
        "Wait ms",
        "Service ms",
    ):
        table.add_column(column)
    for name in runtime.graph.order:
        metric = runtime.metrics[name]
        table.add_row(
            name,
            str(runtime.graph.stages[name].replicas),
            str(metric.queued),
            str(metric.active),
            str(metric.completed),
            str(metric.failed),
            f"{metric.average_wait_s * 1000:.2f}",
            f"{metric.average_service_s * 1000:.2f}",
        )
    return table
