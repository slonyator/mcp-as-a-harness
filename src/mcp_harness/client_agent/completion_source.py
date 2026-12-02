"""Everything the client agent asks the MCP server about completions."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable
from contextlib import aclosing
from typing import Final, Protocol, final

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import ToolError
from fastmcp_events import EventOccurrence, EventSubscription, models

from mcp_harness.client_agent.connection import (
    PROTOCOL_ERROR,
    RETRY_INTERVAL_SECONDS,
    EventsConnection,
    McpUnavailableError,
    Sleep,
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

FETCH_FAILURES: Final[tuple[type[Exception], ...]] = (
    ToolError,
    PROTOCOL_ERROR,
    ValueError,
    RuntimeError,
    McpUnavailableError,
)
"""What `CompletionSource.get_task` raises for a task that cannot be read."""


class Subscription(Protocol):
    """The IDs of completed tasks as they arrive.

    Iteration ends with `ServerLostError` when the MCP server is lost.
    """

    def __aiter__(self) -> AsyncGenerator[str]:
        """Iterate the task IDs as completions arrive."""
        ...


class CompletionSource(Protocol):
    """What the client agent asks about completed tasks."""

    async def get_task(self, task_id: str) -> Task:
        """Return the task stored on the server."""
        ...

    async def subscribe_from_now(self) -> Subscription:
        """Subscribe to completions that happen after this call."""
        ...

    async def resume(self, cursor: str | None) -> Subscription:
        """Subscribe again after `cursor`, however long the server stays away."""
        ...


async def _fetch[TransportT: ClientTransport](
    client: Client[TransportT], task_id: str
) -> Task:
    arguments = get_task_arguments(task_id)
    return task_from_result(await client.call_tool(GET_TASK, arguments))


@final
class _TaskIds:
    """The task ID of each task.completed occurrence."""

    def __init__(self, occurrences: AsyncGenerator[EventOccurrence]) -> None:
        self._occurrences = occurrences

    async def __aiter__(self) -> AsyncGenerator[str]:
        """Yield each task ID; `ServerLostError` passes through."""
        async with aclosing(self._occurrences):
            async for occurrence in self._occurrences:
                yield task_completed_from(occurrence).task_id


async def _subscribe_from_now[TransportT: ClientTransport](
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


def _resume[TransportT: ClientTransport](
    client: Client[TransportT], cursor: str | None
) -> Awaitable[EventSubscription]:
    """Subscribe from `cursor` as an awaitable, which the connection opens.

    Subscribing has nothing to wait for, so the awaitable resolves at once.
    """
    return asyncio.sleep(0, subscribe(client, TASK_COMPLETED, cursor=cursor))


@final
class McpCompletionSource[TransportT: ClientTransport]:
    """Completion questions answered over the events connection."""

    def __init__(
        self, connection: EventsConnection[TransportT], *, sleep: Sleep = asyncio.sleep
    ) -> None:
        """Ask through `connection`, which replaces a dead client."""
        self._connection = connection
        self._sleep = sleep

    async def get_task(self, task_id: str) -> Task:
        """Call get_task on the server."""
        return await self._connection.call(lambda client: _fetch(client, task_id))

    async def subscribe_from_now(self) -> Subscription:
        """Subscribe to task.completed from the server's current position."""
        return _TaskIds(await self._connection.subscribe(_subscribe_from_now))

    async def resume(self, cursor: str | None) -> Subscription:
        """Subscribe on a reconnected client, trying again for as long as it takes."""
        while True:
            try:
                occurrences = await self._connection.subscribe(
                    lambda client: _resume(client, cursor)
                )
                return _TaskIds(occurrences)
            except McpUnavailableError:
                await self._sleep(RETRY_INTERVAL_SECONDS)
