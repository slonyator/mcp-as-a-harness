"""Follow every started Task to its end once for the whole application.

One wait per posted text sees it through to its outcome, logs it and publishes it
to every open stream. This module knows no MCP type: everything it asks about
Tasks goes through a `TaskServer` and a `Coordinator`.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from typing import final

import anyio
import logfire
from opentelemetry import context, trace
from opentelemetry.trace import SpanContext

from mcp_harness.client.coordination import Coordinator
from mcp_harness.client.gateway import Snapshot, TaskServer


class StoppedError(Exception):
    """The waits are not running."""


@final
class Waits:
    """One wait per started Task, and the open streams its outcomes go to.

    Each wait lasts until its text has an outcome, then logs and publishes it
    once, whether or not a stream is open. A stream gets only what is published
    while it is open.
    """

    def __init__(self) -> None:
        """Hold no server until `running` opens."""
        self._server: TaskServer | None = None
        self._coordinator: Coordinator | None = None
        self._waits: dict[asyncio.Task[None], anyio.CancelScope] = {}
        self._streams: set[asyncio.Queue[Snapshot | None]] = set()
        self._closed = False

    def running(
        self, server: TaskServer, coordinator: Coordinator
    ) -> AbstractAsyncContextManager[None]:
        """Start Tasks on `server` and settle them while the context is open."""
        return self._running(server, coordinator)

    async def start(self, description: str) -> str:
        """Start a Task, start its wait and return its id.

        The wait exists once this returns, linked to the span current at the call.

        Raises:
            StoppedError: The waits are not running, or stopped during the start.
        """
        link = trace.get_current_span().get_span_context()
        server, coordinator = self._server, self._coordinator
        if server is None or coordinator is None:
            raise StoppedError
        task_id = await server.start(description)
        if self._server is not server:
            raise StoppedError
        coordinator.track(task_id, description)
        scope = anyio.CancelScope()
        wait = asyncio.create_task(self._run_wait(coordinator, task_id, link, scope))
        self._waits[wait] = scope
        wait.add_done_callback(self._ended)
        return task_id

    def open(self) -> AsyncGenerator[Snapshot]:
        """Return a stream of every outcome published from now on."""
        queue = asyncio.Queue[Snapshot | None]()
        if self._closed:
            queue.put_nowait(None)
        self._streams.add(queue)
        return self._stream(queue)

    def close(self) -> None:
        """End every open stream, and any stream opened from now on."""
        self._closed = True
        for queue in self._streams:
            queue.put_nowait(None)

    @asynccontextmanager
    async def _running(
        self, server: TaskServer, coordinator: Coordinator
    ) -> AsyncGenerator[None]:
        """Hold `server`; on exit end every wait and let it finish.

        A wait that already failed recorded that on its span, so it does not
        fail the exit.
        """
        async with server.listening():
            self._server, self._coordinator = server, coordinator
            try:
                yield
            finally:
                self._server = self._coordinator = None
                for scope in self._waits.values():
                    scope.cancel()
                for wait in tuple(self._waits):
                    with suppress(Exception):
                        await wait

    async def _run_wait(
        self,
        coordinator: Coordinator,
        task_id: str,
        link: SpanContext,
        scope: anyio.CancelScope,
    ) -> None:
        """Settle the Task, in a trace of its own linked to `link`.

        The scope sits inside the span, so ending the wait ends the span
        without an error. An unexpected error ends the Task failed with one
        frame and stays on the span as an error.
        """
        _ = context.attach(context.Context())
        with logfire.span(
            "task wait {task_id}", task_id=task_id, _links=[(link, None)]
        ):
            with scope:
                try:
                    snapshot = await coordinator.settle(task_id)
                except Exception as error:
                    self._report(
                        Snapshot(
                            task_id=task_id,
                            status="failed",
                            error=str(error) or type(error).__name__,
                        )
                    )
                    raise
                self._report(snapshot)
            if scope.cancelled_caught:
                logfire.warning("task wait stopped {task_id}", task_id=task_id)

    def _report(self, snapshot: Snapshot) -> None:
        if snapshot.status == "completed":
            logfire.info("task result {task_id}", task_id=snapshot.task_id)
        elif snapshot.status == "failed":
            logfire.warning("task result failed {task_id}", task_id=snapshot.task_id)
        else:
            logfire.info("task cancelled {task_id}", task_id=snapshot.task_id)
        for queue in self._streams:
            queue.put_nowait(snapshot)

    def _ended(self, wait: asyncio.Task[None]) -> None:
        """Forget the wait and retrieve its failure, already on its span."""
        del self._waits[wait]
        _ = wait.cancelled() or wait.exception()

    async def _stream(
        self, queue: asyncio.Queue[Snapshot | None]
    ) -> AsyncGenerator[Snapshot]:
        try:
            while (snapshot := await queue.get()) is not None:
                yield snapshot
        finally:
            self._streams.discard(queue)
