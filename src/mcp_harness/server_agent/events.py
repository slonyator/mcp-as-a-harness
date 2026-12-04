"""Listen to task.created and process each created task."""

import asyncio
from collections.abc import AsyncIterator
from functools import partial
from typing import NoReturn, final

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp_events import EventOccurrence

from mcp_harness.contract import TASK_CREATED, Feed, Session
from mcp_harness.server_agent.tasks import Agent


@final
class Listener[TransportT: ClientTransport]:
    """The single sequential reader of task.created, resuming from its cursor."""

    def __init__(self, session: Session[TransportT], agent: Agent) -> None:
        """Listen through `session`; `ready` is set once the stream is active."""
        self._session = session
        self._agent = agent
        self.ready = asyncio.Event()

    async def run(self) -> NoReturn:
        """Process task.created occurrences one at a time, forever.

        Raises:
            UnavailableError: The session is gone for good.
        """
        feed = await self._session.follow(TASK_CREATED, on_loss="resume")
        announcing = asyncio.create_task(self._announce(feed))
        occurrences: AsyncIterator[EventOccurrence] = aiter(feed)
        try:
            while True:
                occurrence = await anext(occurrences)
                await self._session.call(partial(self._process, occurrence))
        finally:
            _ = announcing.cancel()

    async def _announce[ClientT: ClientTransport](self, feed: Feed[ClientT]) -> None:
        await feed.wait_active()
        logfire.info("subscribed to {event_type}", event_type=TASK_CREATED)
        self.ready.set()

    async def _process[ClientT: ClientTransport](
        self, occurrence: EventOccurrence, client: Client[ClientT]
    ) -> None:
        await self._agent.process(client, occurrence)
