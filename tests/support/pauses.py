"""A pause that survives cancellation, for the cleanup bound of a wait."""

import asyncio
from contextlib import suppress
from typing import final


@final
class StubbornTimer:
    """A pause that survives cancellation until `release` or its safety deadline."""

    def __init__(self, safety_seconds: float) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self._safety_seconds = safety_seconds

    async def __call__(self, seconds: float) -> None:
        self.entered.set()
        while not self.release.is_set():
            try:
                await asyncio.sleep(seconds)
            except asyncio.CancelledError:
                with suppress(TimeoutError):
                    async with asyncio.timeout(self._safety_seconds):
                        _ = await self.release.wait()
                return
