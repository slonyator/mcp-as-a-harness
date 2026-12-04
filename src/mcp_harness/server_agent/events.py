"""Listen to task.created and process each created task."""

import asyncio
from contextlib import aclosing
from typing import Final, NoReturn, final

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp_events import EventSubscription

from mcp_harness.contract import TASK_CREATED, subscribe
from mcp_harness.server_agent.tasks import Agent

ACTIVATION_POLL_SECONDS: Final = 0.01
RESUBSCRIBE_DELAY_SECONDS: Final = 1.0


class ServerLostError(RuntimeError):
    """The event stream ended and the MCP session is gone."""


@final
class Listener[TransportT: ClientTransport]:
    """The single sequential reader of task.created, resuming from its cursor."""

    def __init__(self, client: Client[TransportT], agent: Agent) -> None:
        """Listen on `client`; `ready` is set once the subscription is active."""
        self._client = client
        self._agent = agent
        self.ready = asyncio.Event()

    async def run(self) -> NoReturn:
        """Process task.created occurrences one at a time, forever."""
        cursor: str | None = None
        while True:
            stream = subscribe(self._client, TASK_CREATED, cursor=cursor)
            try:
                await self._drain(stream)
            except RuntimeError:
                logfire.exception(
                    "event stream failed {event_type}", event_type=TASK_CREATED
                )
            cursor = stream.cursor
            if not self._client.is_connected():
                msg = "MCP session closed; cannot resubscribe"
                raise ServerLostError(msg)
            logfire.warning(
                "resubscribing to {event_type} from {cursor}",
                event_type=TASK_CREATED,
                cursor=cursor,
            )
            await asyncio.sleep(RESUBSCRIBE_DELAY_SECONDS)

    async def _announce_when_active(self, stream: EventSubscription) -> None:
        while True:
            if stream.cursor is not None:
                logfire.info("subscribed to {event_type}", event_type=TASK_CREATED)
                self.ready.set()
                return
            await asyncio.sleep(ACTIVATION_POLL_SECONDS)

    async def _drain(self, stream: EventSubscription) -> None:
        watcher = asyncio.create_task(self._announce_when_active(stream))
        try:
            async with aclosing(aiter(stream)) as occurrences:
                async for occurrence in occurrences:
                    await self._agent.process(self._client, occurrence)
        finally:
            _ = watcher.cancel()
