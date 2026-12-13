"""Capture thread stacks and asyncio call graphs during a slow pytest item."""

import asyncio
import faulthandler
import os
from collections.abc import Callable
from contextlib import suppress
from io import StringIO
from math import isfinite
from pathlib import Path
from tempfile import gettempdir
from threading import Lock, Timer
from typing import cast, final

import pytest

THRESHOLD_ENV = "MCP_HARNESS_WATCHDOG_SECONDS"


@final
class Watchdog:
    """Track running stdlib event loops while pytest owns the process."""

    def __init__(self, config: pytest.Config) -> None:
        raw = os.environ.get(THRESHOLD_ENV, "30")
        try:
            self.seconds = float(raw)
        except ValueError as error:
            raise pytest.UsageError(
                f"{THRESHOLD_ENV} must be a finite positive number"
            ) from error
        if not isfinite(self.seconds) or self.seconds <= 0:
            raise pytest.UsageError(f"{THRESHOLD_ENV} must be a finite positive number")
        self.path = Path(gettempdir()) / f"pytest-watchdog-{os.getpid()}.txt"
        self.lock = Lock()
        self.timer: Timer | None = None
        self.loops: set[asyncio.BaseEventLoop] = set()
        run_forever = asyncio.BaseEventLoop.run_forever

        def tracked(loop: asyncio.BaseEventLoop) -> None:
            with self.lock:
                self.loops.add(loop)
            try:
                run_forever(loop)
            finally:
                with self.lock:
                    self.loops.discard(loop)

        patch = pytest.MonkeyPatch()
        patch.setattr(asyncio.BaseEventLoop, "run_forever", tracked)
        config.add_cleanup(patch.undo)
        config.add_cleanup(self.pytest_runtest_logfinish)

    def write_graphs(self, loop: asyncio.BaseEventLoop, nodeid: str) -> None:
        """Run on the loop thread so coroutine frames are safe to inspect."""
        with StringIO() as graphs:
            _ = graphs.write(f"Asyncio tasks for {nodeid}\n")
            all_tasks = cast(
                "Callable[[asyncio.BaseEventLoop], set[asyncio.Task[None]]]",
                asyncio.all_tasks,
            )
            for task in all_tasks(loop):
                _ = graphs.write(asyncio.format_call_graph(task) + "\n")
            with self.lock, self.path.open("a", encoding="utf-8") as output:
                _ = output.write(graphs.getvalue())

    def dump(self, nodeid: str) -> None:
        """Write thread stacks even when a loop cannot service callbacks."""
        with self.lock, self.path.open("a", encoding="utf-8") as output:
            _ = output.write(f"Stalled test: {nodeid}\n")
            output.flush()
            faulthandler.dump_traceback(file=output, all_threads=True)
            loops = tuple(self.loops)
        for loop in loops:
            with suppress(RuntimeError):
                _ = loop.call_soon_threadsafe(self.write_graphs, loop, nodeid)

    def pytest_runtest_logstart(self, nodeid: str) -> None:
        """Start one timer before the item's setup."""
        timer = Timer(self.seconds, self.dump, args=(nodeid,))
        timer.daemon = True
        self.timer = timer
        timer.start()

    def pytest_runtest_logfinish(self) -> None:
        """Stop and join the timer after the item's teardown."""
        if self.timer is not None:
            self.timer.cancel()
            self.timer.join()
            self.timer = None

    def pytest_report_header(self) -> str:
        """Give the path where diagnostics will appear if a test stalls."""
        return f"Watchdog ({self.seconds:g}s): {self.path}"


def pytest_configure(config: pytest.Config) -> None:
    """Install the watchdog for this pytest session."""
    _ = config.pluginmanager.register(Watchdog(config))
