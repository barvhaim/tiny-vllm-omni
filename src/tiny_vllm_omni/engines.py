"""Deterministic toy engines; these perform no neural inference."""

from __future__ import annotations

import asyncio
import math
import random
from typing import Any

from .models import Request
from .stage import Stage


class AutoregressiveStage(Stage):
    """Toy token generator that makes sequential AR work visible."""

    async def process(self, payload: Any, request: Request) -> str:
        text = str(payload)
        vocabulary = self.config.get("vocabulary", ["tiny", "omni", "async", "stage"])
        delay = float(self.config.get("token_delay", 0))
        rng = random.Random(f"{request.seed}:{self.name}:{text}")
        tokens: list[str] = []
        for _ in range(request.max_steps):
            await asyncio.sleep(delay)
            tokens.append(rng.choice(vocabulary))
        return f"{text} {' '.join(tokens)}"


class DiffusionStage(Stage):
    """Toy iterative denoiser producing a 2D integer grid."""

    async def process(self, payload: Any, request: Request) -> list[list[int]]:
        width = int(self.config.get("width", 12))
        height = int(self.config.get("height", 8))
        steps = int(self.config.get("steps", request.max_steps))
        rng = random.Random(f"{request.seed}:{payload}")
        grid = [[rng.randrange(256) for _ in range(width)] for _ in range(height)]
        target = sum(map(ord, str(payload))) % 256
        for _ in range(max(1, steps)):
            await asyncio.sleep(float(self.config.get("step_delay", 0)))
            grid = [[round((cell + target) / 2) for cell in row] for row in grid]
        return grid


class CodecVocoderStage(Stage):
    """Toy text-to-codec-to-waveform transform returning JSON-safe samples."""

    async def process(self, payload: Any, request: Request) -> dict[str, Any]:
        text = str(payload)
        codes = [ord(char) % 32 for char in text][: int(self.config.get("max_codes", 64))]
        samples: list[float] = []
        samples_per_code = int(self.config.get("samples_per_code", 4))
        for code in codes:
            for sample in range(samples_per_code):
                samples.append(round(math.sin((code + 1) * (sample + 1)), 4))
        await asyncio.sleep(float(self.config.get("delay", 0)))
        return {"format": "toy-pcm", "sample_rate": 8000, "codes": codes, "samples": samples}
