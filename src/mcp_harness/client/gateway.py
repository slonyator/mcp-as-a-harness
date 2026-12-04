"""Everything the client agent asks the MCP server about completions."""

from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import aclosing
from functools import partial
from typing import Protocol, final

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import ToolError
from fastmcp_events import EventOccurrence

from mcp_harness.contract import (
    GET_TASK,
    PROTOCOL_ERROR,
    TASK_COMPLETED,
    Loss,
    Session,
    Task,
    get_task_arguments,
    task_completed_from,
    task_from_result,
)


class UnreadableError(Exception):
    """A task could not be read from the server."""


class NotFoundError(UnreadableError):
    """The server could not find the requested task."""


class Occurrences(Protocol):
    """What a subscription reads: occurrences, as a closable generator."""

    def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        """Iterate the occurrences as they arrive."""
        ...


@final
class Subscription:
    """The IDs of completed tasks as they arrive.

    A subscription from `TaskServer.subscribe` ends when the MCP server is lost.
    One from `TaskServer.follow` resumes instead.
    """

    def __init__(self, occurrences: Occurrences) -> None:
        """Read the task IDs from `occurrences`."""
        self._occurrences = occurrences

    async def __aiter__(self) -> AsyncGenerator[str]:
        """Yield each task ID."""
        async with aclosing(aiter(self._occurrences)) as occurrences:
            async for occurrence in occurrences:
                yield task_completed_from(occurrence).task_id


@final
class TaskServer:
    """Completion questions answered over the MCP session."""

    def __init__[TransportT: ClientTransport](
        self, session: Session[TransportT]
    ) -> None:
        """Ask through `session`, which replaces a lost client."""
        self._get: Callable[[str], Awaitable[Task]] = partial(self._get_on, session)
        self._feed: Callable[[Loss], Awaitable[Occurrences]] = partial(
            self._feed_on, session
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
        """Subscribe to task.completed from the server's current position.

        The subscription ends when the server is lost.
        """
        return Subscription(await self._feed("end"))

    async def follow(self) -> Subscription:
        """Subscribe to task.completed from the server's current position.

        The subscription survives the loss of the server: it resumes from where
        the lost one stopped, trying again every interval for as long as the
        server stays away. A failure while the client is connected propagates.
        """
        return Subscription(await self._feed("retry"))

    @classmethod
    async def _get_on[TransportT: ClientTransport](
        cls, session: Session[TransportT], task_id: str
    ) -> Task:
        return await session.call(partial(cls._fetch, task_id))

    @staticmethod
    async def _feed_on[TransportT: ClientTransport](
        session: Session[TransportT], on_loss: Loss
    ) -> Occurrences:
        return await session.follow(TASK_COMPLETED, on_loss=on_loss)

    @staticmethod
    async def _fetch[TransportT: ClientTransport](
        task_id: str, client: Client[TransportT]
    ) -> Task:
        arguments = get_task_arguments(task_id)
        return task_from_result(await client.call_tool(GET_TASK, arguments))
