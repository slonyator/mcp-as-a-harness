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
    RETRY_INTERVAL_SECONDS,
    Connection,
    ServerLostError,
    Sleep,
    UnavailableError,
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
        self, connection: Connection[TransportT], *, sleep: Sleep = asyncio.sleep
    ) -> None:
        """Ask through `connection`, which replaces a dead client.

        `sleep` paces `follow`'s attempts to resume while the server is away.
        """
        self._sleep: Sleep = sleep
        self._open: Callable[[], Awaitable[AsyncGenerator[EventOccurrence]]] = partial(
            self._open_on, connection
        )
        self._get: Callable[[str], Awaitable[Task]] = partial(self._get_on, connection)
        self._subscribe: Callable[[], Awaitable[Subscription]] = partial(
            self._subscribe_on, connection
        )
        self._reopen: Callable[
            [str | None], Awaitable[AsyncGenerator[EventOccurrence]]
        ] = partial(self._reopen_on, connection)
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

    async def follow(self) -> Subscription:
        """Subscribe to task.completed from the server's current position.

        The subscription survives the loss of the server: it resumes from where
        the lost one stopped, waiting `RETRY_INTERVAL_SECONDS` between attempts
        for as long as the server stays away. A failure while the client is
        connected propagates, and a clean end while it is connected ends it.
        """
        return Subscription(self._followed(await self._open()))

    async def resume(self, cursor: str | None) -> Subscription:
        """Subscribe on a reconnected client after one bounded round of attempts.

        Raises:
            UnavailableError: No client could connect.
        """
        return await self._resume(cursor)

    async def _followed(
        self, occurrences: AsyncGenerator[EventOccurrence]
    ) -> AsyncGenerator[EventOccurrence]:
        """Yield the occurrences, resuming from the cursor after a lost server."""
        while True:
            try:
                async with aclosing(occurrences):
                    async for occurrence in occurrences:
                        yield occurrence
            except ServerLostError as lost:
                occurrences = await self._reopened(lost.cursor)
            else:
                return

    async def _reopened(self, cursor: str | None) -> AsyncGenerator[EventOccurrence]:
        """Subscribe again after `cursor`, however long the server stays away."""
        while True:
            try:
                return await self._reopen(cursor)
            except UnavailableError:
                await self._sleep(RETRY_INTERVAL_SECONDS)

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
    async def _open_on[TransportT: ClientTransport](
        cls, connection: Connection[TransportT]
    ) -> AsyncGenerator[EventOccurrence]:
        return await connection.subscribe(cls._subscription)

    @classmethod
    async def _reopen_on[TransportT: ClientTransport](
        cls, connection: Connection[TransportT], cursor: str | None
    ) -> AsyncGenerator[EventOccurrence]:
        return await connection.subscribe(partial(cls._resumed, cursor))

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
