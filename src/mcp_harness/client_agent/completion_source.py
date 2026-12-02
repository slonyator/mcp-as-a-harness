"""Everything the client agent asks the MCP server about completions."""

from collections.abc import AsyncGenerator
from typing import Final, Protocol, final

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import ToolError

from mcp_harness.client_agent.connection import (
    PROTOCOL_ERROR,
    EventsConnection,
    McpUnavailableError,
)
from mcp_harness.contract import GET_TASK, Task, get_task_arguments, task_from_result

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
class McpCompletionSource[TransportT: ClientTransport]:
    """Completion questions answered over the events connection."""

    def __init__(self, connection: EventsConnection[TransportT]) -> None:
        """Ask through `connection`, which replaces a dead client."""
        self._connection = connection

    async def get_task(self, task_id: str) -> Task:
        """Call get_task on the server."""
        return await self._connection.call(lambda client: _fetch(client, task_id))
