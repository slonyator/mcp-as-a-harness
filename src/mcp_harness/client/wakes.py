"""The wake of a followed Task: who is waiting and the pause an ending cuts short."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import final


@final
class Tasks:
    """What the wakes and the ending readers share about the tasks they run."""

    @staticmethod
    async def joined(tasks: tuple[asyncio.Task[None], ...]) -> None:
        """Return once every task has ended, whatever way each ended."""
        pending = set(tasks)
        gone = asyncio.Event()

        def leave(task: asyncio.Task[None]) -> None:
            pending.discard(task)
            if not pending:
                gone.set()

        for task in tasks:
            task.add_done_callback(leave)
        if not pending:
            gone.set()
        _ = await gone.wait()

    @staticmethod
    def raise_failure(tasks: tuple[asyncio.Task[None], ...]) -> None:
        """Raise the first error of an ended task; a cancelled task has none."""
        for task in tasks:
            if not task.cancelled() and (failure := task.exception()) is not None:
                raise failure


@final
class Waiter:
    """The wait of one followed Task: its pauses end on the timer or on an ending."""

    def __init__(
        self,
        *,
        sleep: Callable[[float], Awaitable[None]],
        bound: float,
    ) -> None:
        """Pause with `sleep`, and bound the cleanup of a pause at `bound` seconds."""
        self._event = asyncio.Event()
        self._event_type = ""
        self._sleep = sleep
        self._bound = bound
        self._timers: set[asyncio.Task[None]] = set()

    def wake(self, event_type: str) -> None:
        """End the current pause, or the next one, with the type of an ending."""
        self._event_type = event_type
        self._event.set()

    async def pause(self, seconds: float) -> str | None:
        """Pause `seconds` or until an ending wakes the wait.

        Returns the type of the ending that ended the pause, or `None` when the
        timer did. The first of the timer and the wake to finish ends the
        pause. A timer that fails ends it with its error, and a cancel of the
        caller is never swallowed by the cleanup of the loser, which is bounded
        by the table's bound.
        """
        over = asyncio.Event()

        async def elapse() -> None:
            try:
                await self._sleep(seconds)
            finally:
                over.set()

        async def listen() -> None:
            try:
                _ = await self._event.wait()
            finally:
                over.set()

        racers = (asyncio.create_task(elapse()), asyncio.create_task(listen()))
        self._own(racers)
        try:
            _ = await over.wait()
        finally:
            for racer in racers:
                _ = racer.cancel()
            async with asyncio.timeout(self._bound):
                await Tasks.joined(racers)
        Tasks.raise_failure(racers)
        if not self._event.is_set():
            return None
        self._event.clear()
        return self._event_type

    def _own(self, racers: tuple[asyncio.Task[None], ...]) -> None:
        """Keep `racers` alive until they end, and read the error of each."""

        def retire(racer: asyncio.Task[None]) -> None:
            self._timers.discard(racer)
            _ = racer.cancelled() or racer.exception()

        for racer in racers:
            self._timers.add(racer)
            racer.add_done_callback(retire)


@final
class Table:
    """The followed Tasks, each with the wait an ending of it wakes."""

    def __init__(
        self, *, sleep: Callable[[float], Awaitable[None]], bound: float
    ) -> None:
        """Pause with `sleep`, and bound the cleanup of a pause at `bound` seconds."""
        self._sleep = sleep
        self._bound = bound
        self._waiters: dict[str, Waiter] = {}

    @asynccontextmanager
    async def waiting(self, task_id: str) -> AsyncGenerator[Waiter]:
        """Register the wait of `task_id` while the context is open."""
        waiter = self._waiters[task_id] = Waiter(sleep=self._sleep, bound=self._bound)
        try:
            yield waiter
        finally:
            del self._waiters[task_id]

    def woken(self, task_id: str, event_type: str) -> None:
        """Wake the wait of `task_id`, if it has one, with the type of its ending."""
        waiter = self._waiters.get(task_id)
        if waiter is not None:
            waiter.wake(event_type)
