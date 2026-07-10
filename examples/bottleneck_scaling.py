"""Compare throughput with one and four replicas at a deliberately slow stage."""

import asyncio
import time

from tiny_vllm_omni import Graph, Orchestrator, Request
from tiny_vllm_omni.engines import AutoregressiveStage


async def benchmark(replicas: int) -> float:
    stage = AutoregressiveStage("bottleneck", replicas, {"token_delay": 0.02})
    started = time.monotonic()
    async with Orchestrator(Graph([stage])) as runtime:
        await asyncio.gather(
            *(runtime.run(Request(f"job-{index}", max_steps=3)) for index in range(8))
        )
    return time.monotonic() - started


async def main() -> None:
    one = await benchmark(1)
    four = await benchmark(4)
    print(f"1 replica: {one:.3f}s")
    print(f"4 replicas: {four:.3f}s")
    print(f"speedup: {one / four:.2f}x")


if __name__ == "__main__":
    asyncio.run(main())
