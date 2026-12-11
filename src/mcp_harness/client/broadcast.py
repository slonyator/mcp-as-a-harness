"""Follow completed tasks once for the whole application and fan them out.

One listener task fetches and logs every completed task. Each open stream keeps
its own subscription, which only decides which tasks that stream gets; the
listener's results supply the tasks. This module knows no MCP type: everything
it asks about completions goes through a `TaskServer`.
"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import (
    AbstractAsyncContextManager,
    aclosing,
    asynccontextmanager,
    suppress,
)
from functools import partial
from typing import final

import anyio
import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from opentelemetry.trace import SpanContext

from mcp_harness.client.gateway import (
    Snapshot,
    Subscription,
    TaskServer,
    UnreadableError,
)
from mcp_harness.contract import Sleep, Task, UnavailableError


class StoppedError(Exception):
    """Completions are no longer recorded."""


class _StreamEndedError(Exception):
    """A wait ended because the listener stopped or the streams were closed."""


class Listener:
    """The listener, its results and the open event streams.

    A task whose fetch failed is kept as `None`. A stopped listener is not
    restarted. Closing ends the open streams and any stream opened later, which
    is not the same as the listener stopping: a stopped listener refuses new
    streams.
    """

    def __init__(self) -> None:
        """Start without a listener, so nothing can be opened yet."""
        self._results: dict[str, asyncio.Future[Task | None]] = {}
        self._server: TaskServer | None = None
        self._stopped: bool = True
        self._closed: bool = False
        self._waiting: set[anyio.CancelScope] = set()

    def running(self, server: TaskServer) -> AbstractAsyncContextManager[None]:
        """Run the listener on `server` for as long as the context is open."""
        return self._running(server)

    async def open(self) -> AsyncGenerator[Task]:
        """Return a stream of every task completed after this call.

        Reconnecting closes the client the listener reads from, so the
        listener is checked again after subscribing.

        Raises:
            StoppedError: Completions are no longer recorded.
        """
        server = self._server
        if self._stopped or server is None:
            raise StoppedError
        subscription = await server.subscribe()
        if self._stopped:
            raise StoppedError
        return self._stream(subscription)

    def close(self) -> None:
        """End every open stream, and any stream opened from now on."""
        self._closed = True
        self._end_waits()

    @asynccontextmanager
    async def _running(self, server: TaskServer) -> AsyncGenerator[None]:
        """Subscribe, then start the one listener; stop it on exit.

        The listener subscribes before startup ends, so no later completion is
        missed. Cancelling the listener is not a failure.
        """
        subscription = await server.follow()
        self._server = server
        self._stopped = False
        task = asyncio.create_task(self._record_from(server, subscription))
        task.add_done_callback(self._listener_done)
        try:
            yield
        finally:
            if task.cancel():
                with suppress(asyncio.CancelledError):
                    await task

    async def _record_from(
        self, server: TaskServer, subscription: Subscription
    ) -> None:
        """Record each task ID once; a resumed subscription can repeat some."""
        async with aclosing(aiter(subscription)) as task_ids:
            async for task_id in task_ids:
                if not self._is_resolved(task_id):
                    await self._record(server, task_id)

    async def _record(self, server: TaskServer, task_id: str) -> None:
        """Fetch the task and resolve it, or resolve None when it cannot be read.

        A failure of the events connection itself ends the subscription, which
        stops the listener.
        """
        try:
            task = await server.get(task_id)
        except UnreadableError, UnavailableError:
            logfire.exception("task result failed {task_id}", task_id=task_id)
            self._result(task_id).set_result(None)
        else:
            logfire.info("task result {task_id}", task_id=task_id)
            self._result(task_id).set_result(task)

    def _listener_done(self, task: asyncio.Task[None]) -> None:
        """Stop the streams; ending any way but a cancel is a failure.

        A stream that merely ended leaves no exception to record.
        """
        self._stopped = True
        self._end_waits()
        if not task.cancelled():
            logfire.error("completion listener failed", _exc_info=task.exception())

    def _is_resolved(self, task_id: str) -> bool:
        return task_id in self._results and self._results[task_id].done()

    def _result(self, task_id: str) -> asyncio.Future[Task | None]:
        """The task's future; a stream may ask before the listener saw its ID."""
        if task_id not in self._results:
            self._results[task_id] = asyncio.Future[Task | None]()
        return self._results[task_id]

    @staticmethod
    async def _next(task_ids: AsyncGenerator[str]) -> str | None:
        """The next task ID, or None once the subscription ended."""
        return await anext(task_ids, None)

    async def _shielded(self, task_id: str) -> Task | None:
        return await asyncio.shield(self._result(task_id))

    def _end_waits(self) -> None:
        for scope in self._waiting:
            scope.cancel()

    async def _until_ended[T](self, wait: Callable[[], Awaitable[T]]) -> T:
        """Return what `wait` returns, unless the listener stops or `close` is called.

        The scope covers one wait, so the same task enters and leaves it.

        Raises:
            _StreamEndedError: The streams ended; the wait is cancelled.
        """
        if self._stopped or self._closed:
            raise _StreamEndedError
        with anyio.CancelScope() as scope:
            self._waiting.add(scope)
            try:
                return await wait()
            finally:
                self._waiting.remove(scope)
        raise _StreamEndedError

    async def _stream(self, subscription: Subscription) -> AsyncGenerator[Task]:
        """Yield the listener's task for every ID on the stream's own subscription.

        Tasks that could not be fetched are skipped. The result is shielded: a
        stream that disconnects must not cancel the others' result.
        """
        async with aclosing(aiter(subscription)) as task_ids:
            try:
                while True:
                    task_id = await self._until_ended(partial(self._next, task_ids))
                    if task_id is None:
                        return
                    task = await self._until_ended(partial(self._shielded, task_id))
                    if task is not None:
                        yield task
            except _StreamEndedError:
                return


@final
class Waits:
    """One wait per started Task, and the open streams its outcomes go to."""

    def __init__(self, *, sleep: Sleep = asyncio.sleep) -> None:
        """Pause with `sleep` between polls."""
        self._sleep = sleep

    def running(self, server: TaskServer) -> AbstractAsyncContextManager[None]:
        """Follow Tasks on `server` for as long as the context is open."""
        del server
        raise NotImplementedError

    async def start[TransportT: ClientTransport](
        self, client: Client[TransportT], description: str, link: SpanContext
    ) -> str:
        """Start a Task on `client`, start its wait and return its id."""
        del client, description, link
        raise NotImplementedError

    def open(self) -> AsyncGenerator[Snapshot]:
        """Return a stream of every outcome published from now on."""
        raise NotImplementedError

    def close(self) -> None:
        """End every open stream, and any stream opened from now on."""
        raise NotImplementedError
