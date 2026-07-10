# Tiny vLLM-Omni Implementation Plan

> **For Hermes:** Execute with subagent-driven development and verify every artifact.

**Goal:** Build a minimal, readable, Mac-compatible implementation of the core runtime ideas behind vLLM-Omni.

**Architecture:** An asyncio stage-graph runtime routes typed requests through independently replicated stages. Each stage has its own queue and workers; connectors transport payloads; an event bus powers a live Rich dashboard. Toy AR, diffusion, and codec engines make heterogeneous execution visible without heavy ML dependencies.

**Tech Stack:** Python 3.11+, asyncio, dataclasses, Typer, Rich, PyYAML, pytest.

---

1. Scaffold package metadata, typed models, stage graph validation, and tests.
2. Implement connectors, per-stage queues/workers, replicas, orchestrator, cancellation, errors, metrics, and tests.
3. Implement toy AR, diffusion, and codec engines plus three examples.
4. Add CLI and live terminal dashboard.
5. Write README, architecture guide, comparison/limitations, contributing guide, and launch-quality demo instructions.
6. Run formatting, static checks, tests, examples, package installation, and macOS CI.
7. Publish the package.
