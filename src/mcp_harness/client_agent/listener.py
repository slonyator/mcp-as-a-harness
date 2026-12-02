"""Follow task.completed events, fetching and logging each completed task once.

`start_listener` runs the one listener per application. Every event stream
keeps its own subscription, which only decides which tasks that stream gets.
The listener resubscribes through the events connection when its server is lost.
"""

import asyncio
import functools
from collections.abc import AsyncGenerator, Awaitable
from contextlib import aclosing
from dataclasses import dataclass
from typing import Protocol

import anyio
import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import ToolError
from fastmcp_events import EventOccurrence, EventSubscription, models

from mcp_harness.client_agent.connection import (
    RETRY_INTERVAL_SECONDS,
    EventsConnection,
    McpUnavailableError,
)
from mcp_harness.client_agent.mcp_errors import PROTOCOL_ERROR
from mcp_harness.contract import (
    GET_TASK,
    TASK_COMPLETED,
    Task,
    get_task_arguments,
    subscribe,
    task_completed_from,
    task_from_result,
)


async def fetch_task[TransportT: ClientTransport](
    client: Client[TransportT], task_id: str
) -> Task:
    """Call get_task on the server."""
    arguments = get_task_arguments(task_id)
    return task_from_result(await client.call_tool(GET_TASK, arguments))


async def subscribe_from_now[TransportT: ClientTransport](
    client: Client[TransportT],
) -> EventSubscription:
    """Subscribe to task.completed from the server's current position.

    A push subscription opens its stream only once it is iterated. Taking the
    cursor first means no completion in between is missed.

    Polling without a cursor returns no events, only the current position.
    `poll_events_mcp` takes an unparameterized `Client`, which strict type
    checking rejects, so this sends the same request through the session.
    """
    request = models.PollEventsRequest(
        params=models.PollEventsParams(name=TASK_COMPLETED)
    )
    position = await client.session.send_request(request, models.PollEventsResult)
    return subscribe(client, TASK_COMPLETED, cursor=position.cursor)


async def fetch_through[TransportT: ClientTransport](
    connection: EventsConnection[TransportT], task_id: str
) -> Task:
    """Call get_task on the connection, which replaces a dead client."""
    return await connection.call(lambda client: fetch_task(client, task_id))


class Occurrences(Protocol):
    """A source of event occurrences, such as an `EventSubscription`."""

    @property
    def cursor(self) -> str | None:
        """Where a new subscription resumes: at or before the last occurrence."""
        ...

    def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        """Iterate the occurrences as they arrive."""
        ...


@dataclass(frozen=True, slots=True)
class Following[TransportT: ClientTransport]:
    """A subscription to task.completed, and the client it reads from."""

    client: Client[TransportT]
    occurrences: Occurrences


class ListenerStoppedError(Exception):
    """The completion listener is no longer running."""


class CompletionResults:
    """The completed tasks the listener has fetched, kept by task ID.

    A task whose fetch failed is kept as `None`.
    """

    def __init__(self) -> None:
        """Start without any result, with the listener running."""
        self._results: dict[str, asyncio.Future[Task | None]] = {}
        self._stopped: bool = False
        self._waiting: set[anyio.CancelScope] = set()

    @property
    def is_stopped(self) -> bool:
        """Whether the listener has stopped, so no further result will arrive."""
        return self._stopped

    def stop(self) -> None:
        """Record that the listener has stopped and end every wait on it."""
        self._stopped = True
        for scope in self._waiting:
            scope.cancel()

    async def unless_stopped[T](self, awaitable: Awaitable[T]) -> T:
        """Return the awaited value, unless the listener stops first.

        The scope covers one wait, so the same task enters and leaves it.

        Raises:
            ListenerStoppedError: The listener stopped; the wait is cancelled.
        """
        with anyio.CancelScope() as scope:
            if self._stopped:
                scope.cancel()
            self._waiting.add(scope)
            try:
                return await awaitable
            finally:
                self._waiting.remove(scope)
        raise ListenerStoppedError

    def is_resolved(self, task_id: str) -> bool:
        """Whether the listener has already handled `task_id`."""
        return task_id in self._results and self._results[task_id].done()

    def resolve(self, task_id: str, task: Task | None) -> None:
        """Hand the fetched task to everyone who asks for `task_id`."""
        self._result(task_id).set_result(task)

    async def get(self, task_id: str) -> Task | None:
        """Wait until the listener has fetched `task_id` and return the task.

        The result is shielded: a stream that disconnects here must not cancel
        the others' result.

        Raises:
            ListenerStoppedError: The listener stopped while this waited.
        """
        return await self.unless_stopped(asyncio.shield(self._result(task_id)))

    def _result(self, task_id: str) -> asyncio.Future[Task | None]:
        """The task's future; a stream may ask before the listener saw its event."""
        if task_id not in self._results:
            self._results[task_id] = asyncio.Future[Task | None]()
        return self._results[task_id]


async def _record_completion[TransportT: ClientTransport](
    connection: EventsConnection[TransportT],
    task_id: str,
    results: CompletionResults,
) -> None:
    """Fetch the task and resolve `results` with it, or with None on failure.

    The connection raises `RuntimeError` here only while its client is
    connected, such as for a result that breaks the tool's schema. A server
    that is gone also ends the listener's stream, which stops the listener.
    """
    try:
        task = await fetch_through(connection, task_id)
    except (
        ToolError,
        PROTOCOL_ERROR,
        ValueError,
        RuntimeError,
        McpUnavailableError,
    ):
        logfire.exception("task result failed {task_id}", task_id=task_id)
        results.resolve(task_id, None)
    else:
        logfire.info("task result {task_id}", task_id=task_id)
        results.resolve(task_id, task)


async def _record_from[TransportT: ClientTransport](
    connection: EventsConnection[TransportT],
    occurrences: Occurrences,
    results: CompletionResults,
) -> None:
    """Record each occurrence's task; a resumed subscription can repeat some."""
    async with aclosing(aiter(occurrences)) as received:
        async for occurrence in received:
            task_id = task_completed_from(occurrence).task_id
            if not results.is_resolved(task_id):
                await _record_completion(connection, task_id, results)


def _resume[TransportT: ClientTransport](
    client: Client[TransportT], cursor: str | None
) -> Awaitable[Following[TransportT]]:
    """Subscribe from `cursor` as an awaitable, which `connection.call` runs.

    Subscribing has nothing to wait for, hence the zero-length sleep.
    """
    following = Following(client, subscribe(client, TASK_COMPLETED, cursor=cursor))
    return asyncio.sleep(0, following)


async def _resubscribe[TransportT: ClientTransport](
    connection: EventsConnection[TransportT], cursor: str | None
) -> Following[TransportT]:
    """Subscribe on a reconnected client, trying again for as long as it takes."""
    while True:
        try:
            return await connection.call(lambda client: _resume(client, cursor))
        except McpUnavailableError:
            await asyncio.sleep(RETRY_INTERVAL_SECONDS)


async def record_completions[TransportT: ClientTransport](
    connection: EventsConnection[TransportT],
    following: Following[TransportT],
    results: CompletionResults,
) -> None:
    """Fetch and log the task behind every task.completed event.

    When the server is lost, resubscribes through `connection` from the last
    cursor, however long the server stays away. Returns when the event stream
    ends with its server still there; any other error is raised.
    """
    while True:
        try:
            await _record_from(connection, following.occurrences, results)
        except Exception:
            if following.client.is_connected():
                raise
        if following.client.is_connected():
            return
        following = await _resubscribe(connection, following.occurrences.cursor)


def _listener_done(results: CompletionResults, listener: asyncio.Task[None]) -> None:
    """Stop `results`; ending any way but a cancel is a failure.

    Cancelling is how the app stops its listener. A stream that merely ended
    leaves no exception to record.
    """
    results.stop()
    if not listener.cancelled():
        logfire.error("completion listener failed", _exc_info=listener.exception())


def start_listener[TransportT: ClientTransport](
    connection: EventsConnection[TransportT],
    following: Following[TransportT],
    results: CompletionResults,
) -> asyncio.Task[None]:
    """Run `record_completions` in a task that stops `results` when it is done.

    A listener that is done is not restarted. Cancel the task to stop it.
    """
    listener = asyncio.create_task(record_completions(connection, following, results))
    listener.add_done_callback(functools.partial(_listener_done, results))
    return listener


async def completed_tasks(
    subscription: Occurrences, results: CompletionResults
) -> AsyncGenerator[Task]:
    """Return the listener's task for every event on a stream's own subscription.

    Tasks that could not be fetched are skipped. The stream ends when the
    listener stops.
    """
    async with aclosing(aiter(subscription)) as occurrences:
        try:
            while occurrence := await results.unless_stopped(anext(occurrences, None)):
                task = await results.get(task_completed_from(occurrence).task_id)
                if task is not None:
                    yield task
        except ListenerStoppedError:
            return
