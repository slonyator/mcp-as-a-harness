"""Listen to task.created and process each created task."""

import asyncio
from collections import deque
from collections.abc import AsyncIterator
from contextlib import aclosing
from functools import partial
from typing import Final, NoReturn, final

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp_events import EventOccurrence
from opentelemetry.context import Context, attach, detach

from mcp_harness.contract import TASK_CREATED, Feed, Session
from mcp_harness.server_agent.tasks import Agent

REMEMBERED_EVENTS: Final = 1_000
"""How many event ids the listener remembers to drop a replayed event.

The server's event log keeps the last 1,000 events of a type, so a replay
reaches no further back, and this follows that size.
"""


@final
class Listener[TransportT: ClientTransport]:
    """The single sequential reader of task.created, resuming from its cursor."""

    def __init__(self, session: Session[TransportT], agent: Agent) -> None:
        """Listen through `session`."""
        self._session = session
        self._agent = agent
        self._seen = deque[str](maxlen=REMEMBERED_EVENTS)

    async def run(self) -> NoReturn:
        """Process task.created occurrences one at a time, each once, forever.

        Raises:
            UnavailableError: The session is gone for good.
        """
        feed = await self._session.follow(TASK_CREATED)
        announcing = asyncio.create_task(self._announce(feed))
        try:
            async with aclosing(aiter(feed)) as stream:
                occurrences: AsyncIterator[EventOccurrence] = stream
                while True:
                    occurrence = await anext(occurrences)
                    if occurrence.event_id in self._seen:
                        logfire.info(
                            "event repeated {event_type} {task_id}",
                            event_type=TASK_CREATED,
                            task_id=occurrence.event_id,
                        )
                        continue
                    self._seen.append(occurrence.event_id)
                    token = attach(Context())
                    try:
                        with logfire.span(
                            "event agent task {task_id}", task_id=occurrence.event_id
                        ):
                            await self._session.call(partial(self._process, occurrence))
                    finally:
                        detach(token)
        finally:
            _ = announcing.cancel()

    async def _announce[ClientT: ClientTransport](self, feed: Feed[ClientT]) -> None:
        await feed.wait_active()
        logfire.info("subscribed to {event_type}", event_type=TASK_CREATED)

    async def _process[ClientT: ClientTransport](
        self, occurrence: EventOccurrence, client: Client[ClientT]
    ) -> None:
        await self._agent.process(client, occurrence)
