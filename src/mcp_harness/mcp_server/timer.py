"""Autonomous one-shot timer that creates a predefined task."""

import asyncio
import math
from asyncio import sleep
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager, suppress
from typing import Final, final

AUTONOMOUS_DELAY_ENV: Final = "MCP_HARNESS_AUTONOMOUS_DELAY_SECONDS"
DEFAULT_AUTONOMOUS_DELAY_SECONDS: Final = 30.0
AUTONOMOUS_DESCRIPTION: Final = (
    "The Model Context Protocol gives AI agents one open interface for "
    "discovering tools, reading resources and receiving events from servers. "
    "In this demo an MCP server keeps tasks in memory, a client agent creates "
    "them from user input, and an event agent processes every new task with a "
    "skill that it loads over MCP at runtime."
)


def read_autonomous_delay(environ: Mapping[str, str]) -> float:
    """Parse the timer delay; exit with a clear message when it is invalid."""
    raw = environ.get(AUTONOMOUS_DELAY_ENV, "").strip()
    if not raw:
        return DEFAULT_AUTONOMOUS_DELAY_SECONDS
    try:
        delay = float(raw)
    except ValueError:
        delay = math.nan
    if not math.isfinite(delay) or delay < 0:
        msg = f"{AUTONOMOUS_DELAY_ENV} must be a non-negative number, got {raw!r}"
        raise SystemExit(msg)
    return delay


@final
class AutonomousTimer:
    """Fire one callback once per instance, after a delay, from a lifespan."""

    def __init__(
        self, fire: Callable[[], Awaitable[None]], delay_seconds: float | None
    ) -> None:
        """Store the callback; a `None` delay disables the timer."""
        self._fire = fire
        self._delay_seconds = delay_seconds
        self._task: asyncio.Task[None] | None = None

    async def _run(self, delay_seconds: float) -> None:
        await sleep(delay_seconds)
        await self._fire()

    @asynccontextmanager
    async def running(self) -> AsyncGenerator[None]:
        """Start the timer on first entry and cancel it on exit."""
        if self._task is None and self._delay_seconds is not None:
            self._task = asyncio.create_task(self._run(self._delay_seconds))
        try:
            yield
        finally:
            if self._task is not None:
                _ = self._task.cancel()
                with suppress(asyncio.CancelledError):
                    await self._task
