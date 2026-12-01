"""Initial MCP connection with bounded retries."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import (
    AbstractAsyncContextManager,
    AsyncExitStack,
    asynccontextmanager,
    suppress,
)
from typing import Final, final

import httpx2
import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport, StreamableHttpTransport
from fastmcp.exceptions import McpError
from fastmcp_events import EventsClientExtension

RETRY_INTERVAL_SECONDS: Final = 1.0

type HttpClient = Client[StreamableHttpTransport]
type Sleep = Callable[[float], Awaitable[None]]

# What a client whose server went away raises, also on leaving its context.
# `MCPError.__init__` takes `Any`, so mypy rejects every reference to the class.
TRANSPORT_ERRORS: Final[tuple[type[Exception], ...]] = (
    httpx2.TransportError,
    McpError,  # type: ignore[misc]
)


class ConnectionFailedError(Exception):
    """The MCP server stayed unreachable for every allowed attempt."""


class McpUnavailableError(Exception):
    """The MCP server stayed unreachable for every reconnect attempt."""


@asynccontextmanager
async def open_client(url: str) -> AsyncGenerator[HttpClient]:
    """Connect a Streamable HTTP client with the Events extension."""
    extensions = [EventsClientExtension()]
    client = Client(StreamableHttpTransport(url), extensions=extensions)
    async with client:
        yield client


async def _enter_with_retry[T](
    stack: AsyncExitStack,
    connect: Callable[[], AbstractAsyncContextManager[T]],
    attempts: int,
    sleep: Sleep,
) -> T:
    for attempt in range(1, attempts + 1):
        try:
            return await stack.enter_async_context(connect())
        except RuntimeError:
            if attempt < attempts:
                await sleep(RETRY_INTERVAL_SECONDS)
    msg = f"MCP server unreachable after {attempts} attempts"
    raise ConnectionFailedError(msg)


@asynccontextmanager
async def connect_with_retry[T](
    connect: Callable[[], AbstractAsyncContextManager[T]],
    *,
    attempts: int,
    sleep: Sleep = asyncio.sleep,
) -> AsyncGenerator[T]:
    """Enter `connect()`, retrying every second up to `attempts` times."""
    async with AsyncExitStack() as stack:
        yield await _enter_with_retry(stack, connect, attempts, sleep)


@final
class EventsConnection[TransportT: ClientTransport]:
    """The events client."""

    def __init__(
        self,
        connect: Callable[[], AbstractAsyncContextManager[Client[TransportT]]],
        *,
        attempts: int,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        """Connect with `connect`, trying up to `attempts` times."""
        self._connect = connect
        self._attempts = attempts
        self._sleep = sleep
        self._stack = AsyncExitStack()
        self._client: Client[TransportT] | None = None
        self._reconnecting: asyncio.Task[Client[TransportT]] | None = None

    async def open(self) -> None:
        """Make the first connection; raise ConnectionFailedError if none works."""
        self._client = await self._enter(self._connect)

    async def call[ResultT](
        self, operation: Callable[[Client[TransportT]], Awaitable[ResultT]]
    ) -> ResultT:
        """Run `operation` on a connected client, replacing a dead one first."""
        return await operation(await self._live_client())

    async def aclose(self) -> None:
        """Close the current client, even one whose server went away."""
        stack, self._stack = self._stack, AsyncExitStack()
        self._client = None
        # `suppress` also removes these errors from an exception group.
        with suppress(*TRANSPORT_ERRORS):
            await stack.aclose()

    async def _enter(
        self, connect: Callable[[], AbstractAsyncContextManager[Client[TransportT]]]
    ) -> Client[TransportT]:
        client = connect_with_retry(connect, attempts=self._attempts, sleep=self._sleep)
        return await self._stack.enter_async_context(client)

    async def _live_client(self) -> Client[TransportT]:
        if self._client is not None and self._client.is_connected():
            return self._client
        reconnecting = self._reconnecting
        if reconnecting is None or reconnecting.done():
            # One reconnect per outage episode, whoever notices it first.
            reconnecting = asyncio.create_task(self._reconnect())
            self._reconnecting = reconnecting
        return await reconnecting

    async def _reconnect(self) -> Client[TransportT]:
        await self._mark_lost()
        attempt = 0

        def counted() -> AbstractAsyncContextManager[Client[TransportT]]:
            nonlocal attempt
            attempt += 1
            return self._connect()

        try:
            self._client = await self._enter(counted)
        except ConnectionFailedError as error:
            raise McpUnavailableError from error
        logfire.info("MCP events connection reopened", attempt=attempt)
        return self._client

    async def _mark_lost(self) -> None:
        if self._client is None:
            return  # Already marked: the connection stays lost until a reconnect.
        logfire.warning("MCP events connection lost")
        await self.aclose()


@asynccontextmanager
async def open_events_connection[TransportT: ClientTransport](
    connect: Callable[[], AbstractAsyncContextManager[Client[TransportT]]],
    *,
    attempts: int,
    sleep: Sleep = asyncio.sleep,
) -> AsyncGenerator[EventsConnection[TransportT]]:
    """Connect the events client and close it on exit."""
    connection = EventsConnection(connect, attempts=attempts, sleep=sleep)
    await connection.open()
    try:
        yield connection
    finally:
        await connection.aclose()
