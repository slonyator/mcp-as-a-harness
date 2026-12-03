"""Everything the client agent asks the MCP server about completions."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable
from contextlib import aclosing
from typing import final

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import ToolError
from fastmcp_events import EventOccurrence, EventSubscription, models

from mcp_harness.client_agent.connection import (
    PROTOCOL_ERROR,
    EventsConnection,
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


class TaskReadError(Exception):
    """A task could not be read from the source."""


class TaskNotFoundError(TaskReadError):
    """The source could not find the requested task."""


async def _fetch[TransportT: ClientTransport](
    client: Client[TransportT], task_id: str
) -> Task:
    arguments = get_task_arguments(task_id)
    return task_from_result(await client.call_tool(GET_TASK, arguments))


@final
class Subscription:
    """The IDs of completed tasks as they arrive.

    Iteration ends with `ServerLostError` when the MCP server is lost.
    """

    def __init__(self, occurrences: AsyncGenerator[EventOccurrence]) -> None:
        """Read the task IDs from `occurrences`."""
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
class McpCompletionSource:
    """Completion questions answered over the events connection."""

    def __init__[TransportT: ClientTransport](
        self, connection: EventsConnection[TransportT]
    ) -> None:
        """Ask through `connection`, which replaces a dead client."""

        async def get_task(task_id: str) -> Task:
            return await connection.call(lambda client: _fetch(client, task_id))

        async def subscribe_from_now() -> Subscription:
            return Subscription(await connection.subscribe(_subscribe_from_now))

        async def resume(cursor: str | None) -> Subscription:
            occurrences = await connection.subscribe(
                lambda client: _resume(client, cursor)
            )
            return Subscription(occurrences)

        self._get_task = get_task
        self._subscribe_from_now = subscribe_from_now
        self._resume = resume

    async def get_task(self, task_id: str) -> Task:
        """Call get_task on the server."""
        try:
            return await self._get_task(task_id)
        except ToolError as error:
            raise TaskNotFoundError(str(error)) from error
        except (PROTOCOL_ERROR, ValueError, RuntimeError) as error:
            raise TaskReadError(str(error)) from error

    async def subscribe_from_now(self) -> Subscription:
        """Subscribe to task.completed from the server's current position."""
        return await self._subscribe_from_now()

    async def resume(self, cursor: str | None) -> Subscription:
        """Subscribe on a reconnected client after one bounded round of attempts.

        Raises:
            McpUnavailableError: No client could connect.
        """
        return await self._resume(cursor)
