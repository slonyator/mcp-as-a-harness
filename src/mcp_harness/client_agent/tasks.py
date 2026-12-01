"""Task access over the connected events client, as the routes use it."""

from dataclasses import dataclass
from typing import Protocol

from fastmcp import Client
from fastmcp.client.transports import ClientTransport

from mcp_harness.client_agent.listener import fetch_task
from mcp_harness.contract import Task


class Tasks(Protocol):
    """Task access that does not depend on the client's transport type."""

    async def get(self, task_id: str) -> Task:
        """Return the task stored on the server."""
        ...


@dataclass(frozen=True, slots=True)
class McpTasks[TransportT: ClientTransport]:
    """Task access over one connected MCP client."""

    client: Client[TransportT]

    async def get(self, task_id: str) -> Task:
        """Call get_task on the server."""
        return await fetch_task(self.client, task_id)
