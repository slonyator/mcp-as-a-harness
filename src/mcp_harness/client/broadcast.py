"""Follow every started Task to its end once for the whole application.

One wait per Task polls it, logs its outcome and publishes it to every open
stream. This module knows no MCP type: everything it asks about Tasks goes
through a `TaskServer`.
"""

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from typing import Final, final

import anyio
import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from opentelemetry import context
from opentelemetry.trace import SpanContext

from mcp_harness.client.gateway import NotFoundError, Snapshot, TaskServer
from mcp_harness.contract import Sleep, UnavailableError

LOST_TASK: Final = "MCP server lost the task"
UNREACHABLE: Final = "MCP server unreachable"


class StoppedError(Exception):
    """The waits are not running."""


@final
class Waits:
    """One wait per started Task, and the open streams its outcomes go to.

    Each wait polls its Task until it ends, then logs and publishes the outcome
    once, whether or not a stream is open. A stream gets only what is published
    while it is open.
    """

    def __init__(self, *, sleep: Sleep = asyncio.sleep) -> None:
        """Pause with `sleep` between polls."""
        self._sleep = sleep
        self._server: TaskServer | None = None
        self._waits: dict[asyncio.Task[None], anyio.CancelScope] = {}
        self._streams: set[asyncio.Queue[Snapshot | None]] = set()
        self._closed = False

    def running(self, server: TaskServer) -> AbstractAsyncContextManager[None]:
        """Follow Tasks on `server` for as long as the context is open."""
        return self._running(server)

    async def start[TransportT: ClientTransport](
        self, client: Client[TransportT], description: str, link: SpanContext
    ) -> str:
        """Start a Task on `client`, start its wait and return its id.

        The wait exists once this returns, linked to the span of `link`.

        Raises:
            StoppedError: The waits are not running, or stopped during the start.
        """
        server = self._server
        if server is None:
            raise StoppedError
        task_id = await server.start(client, description)
        if self._server is not server:
            raise StoppedError
        scope = anyio.CancelScope()
        wait = asyncio.create_task(self._run_wait(server, task_id, link, scope))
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
    async def _running(self, server: TaskServer) -> AsyncGenerator[None]:
        """Hold `server`; on exit end every wait and let it finish.

        A wait that already failed recorded that on its span, so it does not
        fail the exit.
        """
        self._server = server
        try:
            yield
        finally:
            self._server = None
            for scope in self._waits.values():
                scope.cancel()
            for wait in tuple(self._waits):
                with suppress(Exception):
                    await wait

    async def _run_wait(
        self,
        server: TaskServer,
        task_id: str,
        link: SpanContext,
        scope: anyio.CancelScope,
    ) -> None:
        """Poll the Task until it ends, in a trace of its own linked to `link`.

        The scope sits inside the span, so ending the wait ends the span
        without an error. An unexpected error ends the Task failed with one
        frame and stays on the span as an error.
        """
        _ = context.attach(context.Context())
        with (
            logfire.span("task wait {task_id}", task_id=task_id, _links=[(link, None)]),
            scope,
        ):
            try:
                snapshot = await self._followed(server, task_id)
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

    async def _followed(self, server: TaskServer, task_id: str) -> Snapshot:
        """Poll the Task to its end, or until the server lost it or stays away."""
        lost = self._lost(task_id)
        try:
            snapshot, seconds = await server.poll(task_id, lost=lost)
            while snapshot.status == "working":
                await self._sleep(seconds)
                snapshot, seconds = await server.poll(task_id, lost=lost)
        except NotFoundError:
            return Snapshot(task_id=task_id, status="failed", error=LOST_TASK)
        except UnavailableError:
            return Snapshot(task_id=task_id, status="failed", error=UNREACHABLE)
        return snapshot

    @staticmethod
    def _lost(task_id: str) -> Callable[[Exception], None]:
        def log(_error: Exception) -> None:
            logfire.warning("task connection lost {task_id}", task_id=task_id)

        return log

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
