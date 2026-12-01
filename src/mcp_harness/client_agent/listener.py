"""Follow task.completed events, fetching and logging each completed task once.

`start_listener` runs the one listener per application. Every event stream
keeps its own subscription, which only decides which tasks that stream gets.
The listener resubscribes through the events connection when its server is lost.
"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable
from contextlib import aclosing
from dataclasses import dataclass
from typing import Protocol

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp_events import EventOccurrence, EventSubscription, models

from mcp_harness.client_agent.connection import (
    RETRY_INTERVAL_SECONDS,
    EventsConnection,
    McpUnavailableError,
)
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
    """
    # Polling without a cursor returns no events, only the current position.
    # `poll_events_mcp` takes an unparameterized `Client`, which strict type
    # checking rejects, so this sends the same request through the session.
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


class CompletionResults:
    """The completed tasks the listener has fetched, kept by task ID."""

    def __init__(self) -> None:
        """Start without any result, with the listener running."""
        self._results: dict[str, asyncio.Future[Task]] = {}

    def is_resolved(self, task_id: str) -> bool:
        """Whether the listener has already handled `task_id`."""
        return task_id in self._results and self._results[task_id].done()

    def resolve(self, task_id: str, task: Task) -> None:
        """Hand the fetched task to everyone who asks for `task_id`."""
        self._result(task_id).set_result(task)

    async def get(self, task_id: str) -> Task:
        """Wait until the listener has fetched `task_id` and return the task."""
        # A stream that disconnects here must not cancel the others' result.
        return await asyncio.shield(self._result(task_id))

    def _result(self, task_id: str) -> asyncio.Future[Task]:
        # A stream may ask for a task before the listener has seen its event.
        if task_id not in self._results:
            self._results[task_id] = asyncio.Future[Task]()
        return self._results[task_id]


async def _record_completion[TransportT: ClientTransport](
    connection: EventsConnection[TransportT],
    task_id: str,
    results: CompletionResults,
) -> None:
    task = await fetch_through(connection, task_id)
    logfire.info("task result {task_id}", task_id=task_id)
    results.resolve(task_id, task)


async def _record_from[TransportT: ClientTransport](
    connection: EventsConnection[TransportT],
    occurrences: Occurrences,
    results: CompletionResults,
) -> None:
    async with aclosing(aiter(occurrences)) as received:
        async for occurrence in received:
            task_id = task_completed_from(occurrence).task_id
            # A resumed subscription can repeat the last occurrences.
            if not results.is_resolved(task_id):
                await _record_completion(connection, task_id, results)


def _resume[TransportT: ClientTransport](
    client: Client[TransportT], cursor: str | None
) -> Awaitable[Following[TransportT]]:
    following = Following(client, subscribe(client, TASK_COMPLETED, cursor=cursor))
    # `connection.call` runs an awaitable; this one has nothing to wait for.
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


async def completed_tasks(
    subscription: Occurrences, results: CompletionResults
) -> AsyncGenerator[Task]:
    """Return the listener's task for every event on a stream's own subscription."""
    async with aclosing(aiter(subscription)) as occurrences:
        async for occurrence in occurrences:
            yield await results.get(task_completed_from(occurrence).task_id)
