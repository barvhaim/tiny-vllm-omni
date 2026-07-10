"""Command-line entry point."""

from __future__ import annotations

import asyncio
import json
from dataclasses import asdict
from pathlib import Path

import typer
from rich.console import Console
from rich.live import Live

from .config import load_graph
from .dashboard import metrics_table
from .models import Request
from .runtime import Orchestrator

app = typer.Typer(help="Run deterministic toy multimodal stage graphs.")
console = Console()


@app.command()
def run(
    config: Path = typer.Argument(..., exists=True, readable=True),
    prompt: str = typer.Option("Hello", "--prompt", "-p"),
    seed: int = typer.Option(0),
    max_steps: int = typer.Option(8, min=1),
    dashboard: bool = typer.Option(False, help="Show a live per-stage metrics table."),
) -> None:
    """Run one request through a YAML pipeline."""

    async def execute() -> None:
        async with Orchestrator(load_graph(config)) as runtime:
            task = asyncio.create_task(runtime.run(Request(prompt, seed=seed, max_steps=max_steps)))
            if dashboard:
                with Live(metrics_table(runtime), refresh_per_second=10) as live:
                    while not task.done():
                        live.update(metrics_table(runtime))
                        await asyncio.sleep(0.05)
                    live.update(metrics_table(runtime))
            result = await task
            if result.error:
                console.print_json(json.dumps({"error": asdict(result.error)}))
                raise typer.Exit(1)
            console.print_json(json.dumps(result.outputs))

    asyncio.run(execute())


@app.command("validate")
def validate(config: Path = typer.Argument(..., exists=True, readable=True)) -> None:
    """Validate a YAML graph without running it."""
    graph = load_graph(config)
    console.print(f"[green]Valid[/green]: {len(graph.stages)} stages, {len(graph.edges)} edges")


if __name__ == "__main__":
    app()
