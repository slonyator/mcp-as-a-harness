"""Listen to work.available and process each created task."""

import asyncio
from collections import deque
from collections.abc import AsyncIterator
from contextlib import aclosing
from typing import Final, NoReturn, cast, final

import logfire
from fastmcp.client.transports import ClientTransport
from fastmcp_events import EventOccurrence
from opentelemetry.context import Context, attach, detach

from mcp_harness.contract import (
    PROOFREADING,
    WORK_AVAILABLE,
    WORK_CANCELLED,
    Feed,
    Session,
    TaskCancelled,
)
from mcp_harness.server_agent.tasks import Worker

REMEMBERED_EVENTS: Final = 1_000
"""How many event ids the listener remembers to drop a replayed event.

The server's event log keeps the last 1,000 events of a type, so a replay
reaches no further back, and this follows that size.
"""


@final
class Listener[TransportT: ClientTransport]:
    """The single sequential reader of work.available, resuming from its cursor.

    A second reader follows work.cancelled on the same session. A task it names
    that is still queued is never started, and one being processed is
    interrupted; the stop is best effort and is no failure.
    """

    def __init__(self, session: Session[TransportT], worker: Worker) -> None:
        """Listen through `session`."""
        self._session = session
        self._worker = worker
        self._seen = deque[str](maxlen=REMEMBERED_EVENTS)
        self._cancelled = deque[str](maxlen=REMEMBERED_EVENTS)
        self._running: tuple[str, asyncio.Task[None]] | None = None
        self._stopped = False

    async def run(self) -> NoReturn:
        """Process work.available occurrences one at a time, each once, forever.

        Raises:
            UnavailableError: The session is gone for good.
        """
        cancellations = await self._session.follow(WORK_CANCELLED)
        created = await self._session.follow(WORK_AVAILABLE)
        try:
            async with asyncio.TaskGroup() as group:
                _: list[asyncio.Task[None]] = [
                    group.create_task(self._announce(created, cancellations)),
                    group.create_task(self._read_cancellations(cancellations)),
                ]
                await self._process(created)
        except BaseExceptionGroup as failures:
            raise failures.exceptions[0] from None

    async def _process(self, feed: Feed[TransportT]) -> NoReturn:
        async with aclosing(aiter(feed)) as stream:
            occurrences: AsyncIterator[EventOccurrence] = stream
            while True:
                occurrence = await anext(occurrences)
                task_id = occurrence.event_id
                if task_id in self._seen:
                    logfire.info(
                        "event repeated {event_type} {task_id}",
                        event_type=WORK_AVAILABLE,
                        task_id=task_id,
                    )
                    continue
                self._seen.append(task_id)
                parent_id = task_id.removesuffix(f":{PROOFREADING}")
                if parent_id in self._cancelled:
                    logfire.info(
                        "task stopped {task_id}", task_id=task_id, stage="queued"
                    )
                    continue
                token = attach(Context())
                try:
                    with logfire.span("event agent task {task_id}", task_id=task_id):
                        await self._process_one(occurrence, parent_id)
                finally:
                    detach(token)

    async def _process_one(self, occurrence: EventOccurrence, parent_id: str) -> None:
        child = asyncio.create_task(self._worker.process(self._session, occurrence))
        self._running = (parent_id, child)
        self._stopped = False
        try:
            await child
        except asyncio.CancelledError:
            listening = cast("asyncio.Task[None]", asyncio.current_task())
            if not self._stopped or listening.cancelling():
                raise
            logfire.info(
                "task stopped {task_id}", task_id=occurrence.event_id, stage="running"
            )
        finally:
            self._running = None

    async def _read_cancellations(self, feed: Feed[TransportT]) -> None:
        async with aclosing(aiter(feed)) as stream:
            occurrences: AsyncIterator[EventOccurrence] = stream
            while True:
                occurrence = await anext(occurrences)
                task_id = TaskCancelled.parse(occurrence).task_id
                if task_id in self._cancelled:
                    continue
                self._cancelled.append(task_id)
                if self._running is not None and self._running[0] == task_id:
                    self._stopped = self._running[1].cancel()

    async def _announce(
        self, created: Feed[TransportT], cancellations: Feed[TransportT]
    ) -> None:
        await created.wait_active()
        await cancellations.wait_active()
        logfire.info("subscribed to {event_type}", event_type=WORK_AVAILABLE)
        logfire.info("subscribed to {event_type}", event_type=WORK_CANCELLED)
