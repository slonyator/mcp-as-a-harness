"""Everything the client agent asks the MCP server about completions."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable
from contextlib import aclosing
from typing import Final, Protocol, final

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import ToolError
from fastmcp_events import EventSubscription, models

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
    """The IDs of completed tasks as they arrive."""

    @property
    def cursor(self) -> str | None:
        """Where a resumed subscription continues: at or before the last item."""
        ...

    @property
    def lost(self) -> bool:
        """Whether iteration ended because its server was lost."""
        ...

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
class _McpSubscription[TransportT: ClientTransport]:
    """task.completed events as task IDs, read from one client."""

    def __init__(
        self, client: Client[TransportT], subscription: EventSubscription
    ) -> None:
        self._client = client
        self._subscription = subscription

    @property
    def cursor(self) -> str | None:
        return self._subscription.cursor

    @property
    def lost(self) -> bool:
        return not self._client.is_connected()

    async def __aiter__(self) -> AsyncGenerator[str]:
        """Yield each task ID; a failure of a lost client ends the iteration.

        A lost server usually just ends the subscription. It can also fail a
        second subscription that reconnects on the closed session.
        """
        async with aclosing(aiter(self._subscription)) as occurrences:
            try:
                async for occurrence in occurrences:
                    yield task_completed_from(occurrence).task_id
            except Exception:
                if self._client.is_connected():
                    raise


async def _subscribe_from_now[TransportT: ClientTransport](
    client: Client[TransportT],
) -> Subscription:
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
    subscription = subscribe(client, TASK_COMPLETED, cursor=position.cursor)
    return _McpSubscription(client, subscription)


def _resume[TransportT: ClientTransport](
    client: Client[TransportT], cursor: str | None
) -> Awaitable[Subscription]:
    """Subscribe from `cursor` as an awaitable, which `connection.call` runs.

    Subscribing has nothing to wait for, so the awaitable is already done.
    """
    subscription = _McpSubscription(
        client, subscribe(client, TASK_COMPLETED, cursor=cursor)
    )
    done = asyncio.Future[Subscription]()
    done.set_result(subscription)
    return done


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
        return await self._connection.call(_subscribe_from_now)

    async def resume(self, cursor: str | None) -> Subscription:
        """Subscribe on a reconnected client, trying again for as long as it takes."""
        while True:
            try:
                return await self._connection.call(
                    lambda client: _resume(client, cursor)
                )
            except McpUnavailableError:
                await self._sleep(RETRY_INTERVAL_SECONDS)
