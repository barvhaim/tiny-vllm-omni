# Contributing

Thanks for improving this educational runtime.

## Setup

Install [uv](https://docs.astral.sh/uv/getting-started/installation/), then:

```bash
uv sync --group dev
```

## Workflow

1. Add a focused failing test and run it to confirm the failure.
2. Implement the smallest readable fix.
3. Run `uv run pytest -q` and `uv run ruff check .`.
4. Exercise relevant examples and document user-visible behavior.

Keep dependencies lightweight, code typed, and engines explicitly toy/deterministic. Do not describe this project as official, production-ready, or as implementing real neural inference, CUDA, Metal inference, or PagedAttention.

## Pull requests

Explain motivation, behavior, tests, and limitations. Avoid committing generated environments, recordings, model data, or secrets. Contributions are accepted under the MIT license.
