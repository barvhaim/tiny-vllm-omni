# Tiny vLLM-Omni

A small, readable Python 3.11+ project that demonstrates **some runtime ideas** found in multimodal serving systems: stage graphs, isolated queues, replica scaling, transport boundaries, lifecycle events, and observability. It runs on macOS and Linux with toy deterministic engines.

> This is an educational project, not real neural inference and not affiliated with or endorsed by the official vLLM or vLLM-Omni projects.

## Architecture

```mermaid
flowchart LR
  R[Typed Request] --> O[Orchestrator]
  O --> Q1[Thinker queue] --> W1[AR workers]
  W1 --> C[Connector] --> Q2[Talker queue] --> W2[AR workers]
  W2 --> Q3[Vocoder queue] --> W3[Codec worker]
  W3 --> OUT[Typed Output]
  O -. events/metrics .-> D[Rich dashboard]
```

Each stage owns an `asyncio.Queue` and N independent worker tasks. A validated DAG determines routing. Linear pipelines and fan-out to multiple final outputs work; fan-in is deliberately rejected. See [architecture.md](docs/architecture.md).

## Two-minute quickstart

```bash
uv sync --extra dev
uv run tiny-vllm-omni validate examples/thinker_talker_vocoder.yaml
uv run tiny-vllm-omni run examples/thinker_talker_vocoder.yaml -p "Explain queues" --max-steps 3 --dashboard
```

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) first; it manages the Python 3.11+ toolchain and virtual environment for you.

Try toy image diffusion and replica scaling:

```bash
uv run tiny-vllm-omni run examples/text_to_image.yaml -p "a tiny cat" --seed 7
uv run python examples/bottleneck_scaling.py
uv run pytest -q && uv run ruff check .
```

## YAML format

```yaml
stages:
  - name: generate
    engine: ar          # ar | diffusion | codec
    replicas: 2
    config: {token_delay: 0.01}
  - name: audio
    engine: codec
edges:
  - [generate, audio]
```

## Record an animated demo

Install [asciinema](https://asciinema.org/docs/installation), then:

```bash
asciinema rec demo.cast
# run the dashboard quickstart command, then Ctrl-D
asciinema play demo.cast
# optional hosted embed: asciinema upload demo.cast
```

No recording is checked in, keeping the repository small and reproducible.

## Honest comparison with official vLLM-Omni

| This repository | Official serving systems |
|---|---|
| Educational asyncio queues and tasks | Production schedulers and distributed execution |
| Deterministic string/grid/sample toys | Real model runners and model weights |
| JSON round-trip transport simulation | Real IPC/network/device transport |
| Counters and average timings | Production-grade telemetry and profiling |
| CPU-only, macOS-friendly | Hardware-accelerated inference stacks |

### Explicit limitations

- No neural inference, model loading, tokenization, training, or quality claims.
- No CUDA, Metal acceleration, PagedAttention, KV-cache management, continuous batching, or tensor/pipeline parallelism.
- No real audio/image encoding; outputs are JSON-safe toy arrays.
- No persistence, authentication, HTTP server, distributed fault tolerance, backpressure policy, or process isolation.
- Fan-in/join nodes and streaming partial outputs are not implemented.
- Cancellation is cooperative; synchronous stage code can still block the event loop.
- Metrics are process-local and reset with each orchestrator.

## Development

Read [CONTRIBUTING.md](CONTRIBUTING.md). The MIT license is in [LICENSE](LICENSE).
