"""Task access over the events connection, as the routes use it."""

from collections.abc import AsyncGenerator
from contextlib import aclosing
from dataclasses import dataclass
from typing import Protocol

from fastmcp import Client
from fastmcp.client.transports import ClientTransport

from mcp_harness.client_agent.connection import EventsConnection
from mcp_harness.client_agent.listener import (
    CompletionResults,
    ListenerStoppedError,
    completed_tasks,
    fetch_through,
    subscribe_from_now,
)
from mcp_harness.contract import Task


class Tasks(Protocol):
    """Task access that does not depend on the client's transport type."""

    async def get(self, task_id: str) -> Task:
        """Return the task stored on the server."""
        ...

    async def completions(self) -> AsyncGenerator[Task]:
        """Return a stream of every task completed after this call.

        Raises:
            ListenerStoppedError: Completions are no longer recorded.
        """
        ...


async def _until_server_lost[TransportT: ClientTransport](
    client: Client[TransportT], tasks: AsyncGenerator[Task]
) -> AsyncGenerator[Task]:
    """Yield from `tasks`, ending them if they fail because `client` died.

    A lost server usually just ends the subscription. It can also fail a second
    subscription that reconnects on the closed session.
    """
    async with aclosing(tasks):
        try:
            async for task in tasks:
                yield task
        except Exception:
            if client.is_connected():
                raise


async def _subscribe[TransportT: ClientTransport](
    client: Client[TransportT], results: CompletionResults
) -> AsyncGenerator[Task]:
    """Subscribe to task.completed; the listener's results supply the tasks."""
    subscription = await subscribe_from_now(client)
    return _until_server_lost(client, completed_tasks(subscription, results))


@dataclass(frozen=True, slots=True)
class McpTasks[TransportT: ClientTransport]:
    """Task access over the events connection, which replaces a dead client."""

    connection: EventsConnection[TransportT]
    results: CompletionResults

    async def get(self, task_id: str) -> Task:
        """Call get_task on the server."""
        return await fetch_through(self.connection, task_id)

    async def completions(self) -> AsyncGenerator[Task]:
        """Subscribe to task.completed and return the completed tasks.

        Reconnecting closes the client the listener reads from, so the
        listener is checked again afterwards.
        """
        self._require_listener()
        completions = await self.connection.call(
            lambda client: _subscribe(client, self.results)
        )
        self._require_listener()
        return completions

    def _require_listener(self) -> None:
        if self.results.is_stopped:
            raise ListenerStoppedError
