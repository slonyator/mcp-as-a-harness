"""Follow completed tasks once for the whole application and fan them out.

One listener task fetches and logs every completed task. Each open stream keeps
its own subscription, which only decides which tasks that stream gets; the
listener's results supply the tasks. This module knows no MCP type: everything
it asks about completions goes through a `McpCompletionSource`.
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

import anyio
import logfire

from mcp_harness.client_agent.connection import (
    RETRY_INTERVAL_SECONDS,
    McpUnavailableError,
    ServerLostError,
    Sleep,
)
from mcp_harness.client_agent.gateway import (
    McpCompletionSource,
    Subscription,
    TaskReadError,
)
from mcp_harness.contract import Task


class CompletionsStoppedError(Exception):
    """Completions are no longer recorded."""


class _StreamEndedError(Exception):
    """A wait ended because the listener stopped or the streams were closed."""


class Completions:
    """The listener, its results and the open event streams.

    A task whose fetch failed is kept as `None`. A stopped listener is not
    restarted. Closing ends the open streams and any stream opened later, which
    is not the same as the listener stopping: a stopped listener refuses new
    streams.
    """

    def __init__(self, *, sleep: Sleep = asyncio.sleep) -> None:
        """Start without a listener, so nothing can be opened yet.

        `sleep` paces the listener's attempts to resume while the server is away.
        """
        self._sleep: Sleep = sleep
        self._results: dict[str, asyncio.Future[Task | None]] = {}
        self._source: McpCompletionSource | None = None
        self._stopped: bool = True
        self._closed: bool = False
        self._waiting: set[anyio.CancelScope] = set()

    def running(self, source: McpCompletionSource) -> AbstractAsyncContextManager[None]:
        """Run the listener on `source` for as long as the context is open."""
        return self._running(source)

    async def open(self) -> AsyncGenerator[Task]:
        """Return a stream of every task completed after this call.

        Reconnecting closes the client the listener reads from, so the
        listener is checked again after subscribing.

        Raises:
            CompletionsStoppedError: Completions are no longer recorded.
        """
        source = self._source
        if self._stopped or source is None:
            raise CompletionsStoppedError
        subscription = await source.subscribe_from_now()
        if self._stopped:
            raise CompletionsStoppedError
        return self._stream(subscription)

    def close(self) -> None:
        """End every open stream, and any stream opened from now on."""
        self._closed = True
        self._end_waits()

    @asynccontextmanager
    async def _running(self, source: McpCompletionSource) -> AsyncGenerator[None]:
        """Subscribe, then start the one listener; stop it on exit.

        The listener subscribes before startup ends, so no later completion is
        missed. Cancelling the listener is not a failure.
        """
        subscription = await source.subscribe_from_now()
        self._source = source
        self._stopped = False
        listener = asyncio.create_task(self._listen(source, subscription))
        listener.add_done_callback(self._listener_done)
        try:
            yield
        finally:
            if listener.cancel():
                with suppress(asyncio.CancelledError):
                    await listener

    async def _listen(
        self, source: McpCompletionSource, subscription: Subscription
    ) -> None:
        """Record every completion, resuming from the cursor after a lost server."""
        while True:
            try:
                await self._record_from(source, subscription)
            except ServerLostError as lost:
                subscription = await self._resume(source, lost.cursor)
            else:
                return

    async def _resume(
        self, source: McpCompletionSource, cursor: str | None
    ) -> Subscription:
        """Subscribe again after `cursor`, however long the server stays away."""
        while True:
            try:
                return await source.resume(cursor)
            except McpUnavailableError:
                await self._sleep(RETRY_INTERVAL_SECONDS)

    async def _record_from(
        self, source: McpCompletionSource, subscription: Subscription
    ) -> None:
        """Record each task ID once; a resumed subscription can repeat some."""
        async with aclosing(aiter(subscription)) as task_ids:
            async for task_id in task_ids:
                if not self._is_resolved(task_id):
                    await self._record(source, task_id)

    async def _record(self, source: McpCompletionSource, task_id: str) -> None:
        """Fetch the task and resolve it, or resolve None when it cannot be read.

        A failure of the events connection itself ends the subscription, which
        stops the listener.
        """
        try:
            task = await source.get_task(task_id)
        except TaskReadError, McpUnavailableError:
            logfire.exception("task result failed {task_id}", task_id=task_id)
            self._result(task_id).set_result(None)
        else:
            logfire.info("task result {task_id}", task_id=task_id)
            self._result(task_id).set_result(task)

    def _listener_done(self, listener: asyncio.Task[None]) -> None:
        """Stop the streams; ending any way but a cancel is a failure.

        A stream that merely ended leaves no exception to record.
        """
        self._stopped = True
        self._end_waits()
        if not listener.cancelled():
            logfire.error("completion listener failed", _exc_info=listener.exception())

    def _is_resolved(self, task_id: str) -> bool:
        return task_id in self._results and self._results[task_id].done()

    def _result(self, task_id: str) -> asyncio.Future[Task | None]:
        """The task's future; a stream may ask before the listener saw its ID."""
        if task_id not in self._results:
            self._results[task_id] = asyncio.Future[Task | None]()
        return self._results[task_id]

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
                    task_id = await self._until_ended(lambda: anext(task_ids, None))
                    if task_id is None:
                        return
                    task = await self._until_ended(partial(self._shielded, task_id))
                    if task is not None:
                        yield task
            except _StreamEndedError, ServerLostError:
                return
