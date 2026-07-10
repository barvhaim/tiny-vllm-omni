# Architecture

## Goals

Tiny vLLM-Omni separates orchestration, scheduling, transport, and model-like work while keeping every implementation small enough to read. All execution is in one Python process and is portable to macOS.

## Request path

1. `Graph` validates unique stage names, edge endpoints, acyclicity, and the intentional no-fan-in constraint.
2. `Orchestrator.start()` creates one queue per stage and `replicas` worker tasks.
3. `run()` emits request lifecycle events and submits roots.
4. A worker measures queue wait and service time, calls `Stage.process`, and resolves a future.
5. The connector transfers a result to each child. `SerializationConnector` uses a JSON round-trip to expose serialization constraints.
6. Leaves become the keyed final outputs. A stage exception becomes `StageError`; caller cancellation emits a cancellation event.

```text
request -> root queue -> worker -> connector -> child queue -> worker -> leaf output
                 \---------------- event bus ----------------/      |
                  \--------------- metrics -----------------/       |
```

## Concurrency and scaling

Replicas consume from the same stage queue, so multiple requests can progress through a bottleneck concurrently. A single request is not split across replicas. Queue depth, active work, completion/failure counts, and aggregate wait/service durations are maintained for every stage.

## Extension points

Subclass `Stage` and implement `async process(payload, request)`. Add the type to `config.ENGINES` if YAML construction is desired. Implement `Connector.transfer` to experiment with transport boundaries. Subscribe to `EventBus` for custom telemetry.

## Cancellation and shutdown

Awaiting request tasks are cancellable. Each request owns a cancellation event shared by all of its queued and running stage work. Queued work is skipped, while running `Stage.process()` tasks are explicitly cancelled and awaited. Context-manager shutdown cancels and joins all workers. Like all asyncio cancellation, synchronous blocking code cannot be interrupted until it returns control to the event loop.

## Non-goals

This runtime does not emulate GPU scheduling or claim parity with vLLM-Omni. In particular, it has no PagedAttention, continuous batching, distributed workers, model inference, or production reliability guarantees.
