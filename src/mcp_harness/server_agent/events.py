"""Listen to task.created and process each created task."""

import asyncio
from contextlib import aclosing
from typing import Final, NoReturn, final

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import FastMCPError
from fastmcp_events import EventOccurrence, EventSubscription

from mcp_harness.contract import TASK_CREATED, subscribe, task_created_from
from mcp_harness.server_agent.tasks import Agent

ACTIVATION_POLL_SECONDS: Final = 0.01
RESUBSCRIBE_DELAY_SECONDS: Final = 1.0
TASK_ERRORS: Final = (RuntimeError, ValueError, FastMCPError)
"""Failures of one task.

Agent and model errors are RuntimeErrors, invalid data and skills are
ValueErrors, and failed tool calls raise ToolError.
"""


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

    async def _process_logged(self, occurrence: EventOccurrence) -> None:
        try:
            task_id = task_created_from(occurrence).task_id
            logfire.info(
                "event received {event_type} {task_id}",
                event_type=TASK_CREATED,
                task_id=task_id,
            )
            await self._agent.process(self._client, task_id)
        except TASK_ERRORS:
            logfire.exception("task failed {task_id}", task_id=occurrence.event_id)

    async def _drain(self, stream: EventSubscription) -> None:
        watcher = asyncio.create_task(self._announce_when_active(stream))
        try:
            async with aclosing(aiter(stream)) as occurrences:
                async for occurrence in occurrences:
                    await self._process_logged(occurrence)
        finally:
            _ = watcher.cancel()
