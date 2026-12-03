"""Everything the client agent asks the MCP server about completions."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import aclosing
from functools import partial
from typing import final

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import ToolError
from fastmcp_events import EventOccurrence, EventSubscription, models

from mcp_harness.client.events import (
    PROTOCOL_ERROR,
    Connection,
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


class UnreadableError(Exception):
    """A task could not be read from the server."""


class NotFoundError(UnreadableError):
    """The server could not find the requested task."""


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


@final
class TaskServer:
    """Completion questions answered over the events connection."""

    def __init__[TransportT: ClientTransport](
        self, connection: Connection[TransportT]
    ) -> None:
        """Ask through `connection`, which replaces a dead client."""
        self._get: Callable[[str], Awaitable[Task]] = partial(self._get_on, connection)
        self._subscribe: Callable[[], Awaitable[Subscription]] = partial(
            self._subscribe_on, connection
        )
        self._resume: Callable[[str | None], Awaitable[Subscription]] = partial(
            self._resume_on, connection
        )

    async def get(self, task_id: str) -> Task:
        """Call get_task on the server."""
        try:
            return await self._get(task_id)
        except ToolError as error:
            raise NotFoundError(str(error)) from error
        except (PROTOCOL_ERROR, ValueError, RuntimeError) as error:
            raise UnreadableError(str(error)) from error

    async def subscribe(self) -> Subscription:
        """Subscribe to task.completed from the server's current position."""
        return await self._subscribe()

    async def resume(self, cursor: str | None) -> Subscription:
        """Subscribe on a reconnected client after one bounded round of attempts.

        Raises:
            UnavailableError: No client could connect.
        """
        return await self._resume(cursor)

    @classmethod
    async def _get_on[TransportT: ClientTransport](
        cls, connection: Connection[TransportT], task_id: str
    ) -> Task:
        return await connection.call(partial(cls._fetch, task_id))

    @classmethod
    async def _subscribe_on[TransportT: ClientTransport](
        cls, connection: Connection[TransportT]
    ) -> Subscription:
        return Subscription(await connection.subscribe(cls._subscription))

    @classmethod
    async def _resume_on[TransportT: ClientTransport](
        cls, connection: Connection[TransportT], cursor: str | None
    ) -> Subscription:
        occurrences = await connection.subscribe(partial(cls._resumed, cursor))
        return Subscription(occurrences)

    @staticmethod
    async def _fetch[TransportT: ClientTransport](
        task_id: str, client: Client[TransportT]
    ) -> Task:
        arguments = get_task_arguments(task_id)
        return task_from_result(await client.call_tool(GET_TASK, arguments))

    @staticmethod
    async def _subscription[TransportT: ClientTransport](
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

    @staticmethod
    def _resumed[TransportT: ClientTransport](
        cursor: str | None, client: Client[TransportT]
    ) -> Awaitable[EventSubscription]:
        """Subscribe from `cursor` as an awaitable, which the connection opens.

        Subscribing has nothing to wait for, so the awaitable resolves at once.
        """
        return asyncio.sleep(0, subscribe(client, TASK_COMPLETED, cursor=cursor))
