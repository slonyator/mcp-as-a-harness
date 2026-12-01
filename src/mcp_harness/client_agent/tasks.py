"""Task access over the events connection, as the routes use it."""

from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Protocol

from fastmcp import Client
from fastmcp.client.transports import ClientTransport

from mcp_harness.client_agent.connection import EventsConnection
from mcp_harness.client_agent.listener import (
    completed_tasks,
    fetch_task,
    subscribe_from_now,
)
from mcp_harness.contract import Task


class Tasks(Protocol):
    """Task access that does not depend on the client's transport type."""

    async def get(self, task_id: str) -> Task:
        """Return the task stored on the server."""
        ...

    async def completions(self) -> AsyncGenerator[Task]:
        """Return a stream of every task completed after this call."""
        ...


async def _subscribe[TransportT: ClientTransport](
    client: Client[TransportT],
) -> AsyncGenerator[Task]:
    """Subscribe to task.completed and fetch the tasks with the same client."""
    subscription = await subscribe_from_now(client)
    return completed_tasks(client, subscription)


@dataclass(frozen=True, slots=True)
class McpTasks[TransportT: ClientTransport]:
    """Task access over the events connection, which replaces a dead client."""

    connection: EventsConnection[TransportT]

    async def get(self, task_id: str) -> Task:
        """Call get_task on the server."""
        return await self.connection.call(lambda client: fetch_task(client, task_id))

    async def completions(self) -> AsyncGenerator[Task]:
        """Subscribe to task.completed and return the completed tasks."""
        return await self.connection.call(_subscribe)
