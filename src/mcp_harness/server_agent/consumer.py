"""Consume task.created and process each created task.

The consumer is the single sequential reader of task.created, resuming from its
cursor. Processing one occurrence fetches the task and the skill, runs the
agent and completes the task.
"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import aclosing
from typing import Final, NoReturn, Protocol

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import FastMCPError
from fastmcp_events import EventOccurrence

from mcp_harness.contract import TASK_CREATED, subscribe, task_created_from
from mcp_harness.server_agent.tasks import Agent

ACTIVATION_POLL_SECONDS: Final = 0.01
RESUBSCRIBE_DELAY_SECONDS: Final = 1.0
TASK_ERRORS: Final = (RuntimeError, ValueError, FastMCPError)
"""Failures of one task.

Agent and model errors are RuntimeErrors, invalid data and skills are
ValueErrors, and failed tool calls raise ToolError.
"""


class EventStream(Protocol):
    """The part of an EventSubscription that the consumer uses."""

    @property
    def cursor(self) -> str | None:
        """The position to resume from."""
        ...

    def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        """Iterate occurrences as they arrive."""
        ...


type OpenStream = Callable[[str | None], EventStream]
type Sleep = Callable[[float], Awaitable[None]]


class StreamLostError(RuntimeError):
    """The event stream ended and the MCP session is gone."""


def task_created_stream[TransportT: ClientTransport](
    client: Client[TransportT],
) -> OpenStream:
    """Open push subscriptions to task.created on `client`."""

    def open_stream(cursor: str | None) -> EventStream:
        return subscribe(client, TASK_CREATED, cursor=cursor)

    return open_stream


async def _announce_when_active(stream: EventStream, ready: asyncio.Event) -> None:
    """Log and signal once the server has activated the stream."""
    while True:
        if stream.cursor is not None:
            logfire.info("subscribed to {event_type}", event_type=TASK_CREATED)
            ready.set()
            return
        await asyncio.sleep(ACTIVATION_POLL_SECONDS)


async def _process_logged[TransportT: ClientTransport](
    client: Client[TransportT], occurrence: EventOccurrence, agent: Agent
) -> None:
    try:
        task_id = task_created_from(occurrence).task_id
        logfire.info(
            "event received {event_type} {task_id}",
            event_type=TASK_CREATED,
            task_id=task_id,
        )
        await agent.process(client, task_id)
    except TASK_ERRORS:
        logfire.exception("task failed {task_id}", task_id=occurrence.event_id)


async def _drain[TransportT: ClientTransport](
    client: Client[TransportT],
    agent: Agent,
    stream: EventStream,
    ready: asyncio.Event,
) -> None:
    watcher = asyncio.create_task(_announce_when_active(stream, ready))
    try:
        async with aclosing(aiter(stream)) as occurrences:
            async for occurrence in occurrences:
                await _process_logged(client, occurrence, agent)
    finally:
        _ = watcher.cancel()


async def consume[TransportT: ClientTransport](
    client: Client[TransportT],
    agent: Agent,
    *,
    ready: asyncio.Event | None = None,
    open_stream: OpenStream | None = None,
    sleep: Sleep = asyncio.sleep,
) -> NoReturn:
    """Process task.created occurrences one at a time, forever."""
    opener = task_created_stream(client) if open_stream is None else open_stream
    active = asyncio.Event() if ready is None else ready
    cursor: str | None = None
    while True:
        stream = opener(cursor)
        try:
            await _drain(client, agent, stream, active)
        except RuntimeError:
            logfire.exception(
                "event stream failed {event_type}", event_type=TASK_CREATED
            )
        cursor = stream.cursor
        if not client.is_connected():
            msg = "MCP session closed; cannot resubscribe"
            raise StreamLostError(msg)
        logfire.warning(
            "resubscribing to {event_type} from {cursor}",
            event_type=TASK_CREATED,
            cursor=cursor,
        )
        await sleep(RESUBSCRIBE_DELAY_SECONDS)
