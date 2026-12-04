"""Listen to task.created and process each created task."""

import asyncio
from functools import partial
from typing import Final, NoReturn, final

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import FastMCPError
from fastmcp_events import EventOccurrence

from mcp_harness.contract import (
    RETRY_INTERVAL_SECONDS,
    TASK_CREATED,
    Feed,
    Session,
    task_created_from,
)
from mcp_harness.server_agent.tasks import Agent

TASK_ERRORS: Final = (RuntimeError, ValueError, FastMCPError)
"""Failures of one task.

Agent and model errors are RuntimeErrors, invalid data and skills are
ValueErrors, and failed tool calls raise ToolError.
"""


@final
class Listener[TransportT: ClientTransport]:
    """The single sequential reader of task.created, resuming from its cursor."""

    def __init__(self, session: Session[TransportT], agent: Agent) -> None:
        """Listen through `session`; `ready` is set once the feed is open."""
        self._session = session
        self._agent = agent
        self.ready = asyncio.Event()

    async def run(self) -> NoReturn:
        """Process task.created occurrences one at a time, forever.

        Raises:
            UnavailableError: The session is gone for good.
        """
        feed = await self._session.follow(TASK_CREATED, on_loss="resume")
        logfire.info("subscribed to {event_type}", event_type=TASK_CREATED)
        self.ready.set()
        while True:
            try:
                await self._drain(feed)
            except RuntimeError:
                logfire.exception(
                    "event stream failed {event_type}", event_type=TASK_CREATED
                )
            logfire.warning(
                "resubscribing to {event_type} from {cursor}",
                event_type=TASK_CREATED,
                cursor=feed.cursor,
            )
            await asyncio.sleep(RETRY_INTERVAL_SECONDS)

    async def _process_logged(self, occurrence: EventOccurrence) -> None:
        try:
            task_id = task_created_from(occurrence).task_id
            logfire.info(
                "event received {event_type} {task_id}",
                event_type=TASK_CREATED,
                task_id=task_id,
            )
            await self._session.call(partial(self._process, task_id))
        except TASK_ERRORS:
            logfire.exception("task failed {task_id}", task_id=occurrence.event_id)

    async def _process[ClientT: ClientTransport](
        self, task_id: str, client: Client[ClientT]
    ) -> None:
        await self._agent.process(client, task_id)

    async def _drain(self, feed: Feed[TransportT]) -> None:
        async for occurrence in feed:
            await self._process_logged(occurrence)
