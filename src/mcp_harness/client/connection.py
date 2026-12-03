"""MCP connections with bounded retries, and replacing a dead events client."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import (
    AbstractAsyncContextManager,
    AsyncExitStack,
    aclosing,
    asynccontextmanager,
    suppress,
)
from typing import Final, Protocol, final

import httpx2
import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport, StreamableHttpTransport
from fastmcp.exceptions import ToolError
from fastmcp_events import EventOccurrence, EventsClientExtension
from mcp import MCPError

RETRY_INTERVAL_SECONDS: Final = 1.0

PROTOCOL_ERROR: Final[type[Exception]] = MCPError
"""What a request raises for an error response, a timeout or a closed connection.

The MCP SDK's protocol error, as a type the strict modules can name.
"""

type HttpClient = Client[StreamableHttpTransport]
type Sleep = Callable[[float], Awaitable[None]]

CONNECTION_ERRORS: Final = (
    httpx2.TransportError,
    httpx2.HTTPStatusError,
    PROTOCOL_ERROR,
)
"""What a server that is gone or not working makes a client raise.

A client raises these on connecting and on leaving its context.
"""


class ConnectionFailedError(Exception):
    """The MCP server stayed unreachable for every allowed attempt."""


class McpUnavailableError(Exception):
    """The MCP server stayed unreachable for every reconnect attempt."""


class EventStream(Protocol):
    """What `EventsConnection.subscribe` reads: occurrences and a resume cursor."""

    @property
    def cursor(self) -> str | None:
        """Where a new stream continues: at or before the last occurrence."""
        ...

    def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        """Iterate the occurrences as they arrive."""
        ...


@final
class ServerLostError(Exception):
    """A subscription ended because its MCP server was lost.

    `cursor` is where a new subscription continues: at or before the last
    occurrence the lost one yielded.
    """

    def __init__(self, cursor: str | None) -> None:
        """Carry the `cursor` a new subscription resumes from."""
        super().__init__(cursor)
        self.cursor: str | None = cursor


async def _settle[ResultT](task: asyncio.Task[ResultT]) -> None:
    """Wait until `task` is done, without raising its error or cancelling it."""
    _done, _pending = await asyncio.wait([task])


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
    retry_on: tuple[type[Exception], ...],
) -> T:
    """Enter `connect()` until it succeeds or `attempts` run out.

    `suppress` also removes the `retry_on` errors from an exception group.
    """
    for attempt in range(1, attempts + 1):
        with suppress(*retry_on):
            return await stack.enter_async_context(connect())
        if attempt < attempts:
            await sleep(RETRY_INTERVAL_SECONDS)
    msg = f"MCP server unreachable after {attempts} attempts"
    raise ConnectionFailedError(msg)


@asynccontextmanager
async def _connect_with_retry[T](
    connect: Callable[[], AbstractAsyncContextManager[T]],
    *,
    attempts: int,
    sleep: Sleep = asyncio.sleep,
    retry_on: tuple[type[Exception], ...],
) -> AsyncGenerator[T]:
    """Enter `connect()`, retrying every second up to `attempts` times.

    An error that is not in `retry_on` propagates at once.
    """
    async with AsyncExitStack() as stack:
        yield await _enter_with_retry(stack, connect, attempts, sleep, retry_on)


@final
class EventsConnection[TransportT: ClientTransport]:
    """The events client, replaced by a fresh one after its server went away.

    A client that lost its server never recovers, so the next call reconnects.
    """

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
        self._client = await self._enter(self._connect, (RuntimeError,))

    async def call[ResultT](
        self, operation: Callable[[Client[TransportT]], Awaitable[ResultT]]
    ) -> ResultT:
        """Run `operation` on a connected client, replacing a dead one first.

        An operation that loses its client runs once more on a new one. A
        `ToolError` is the server's answer and passes through, as does any error
        raised while the client stays connected.

        Raises:
            McpUnavailableError: No client could connect, or the new one died too.
        """
        client = await self._live_client()
        try:
            return await operation(client)
        except ToolError:
            raise
        except Exception:
            if client.is_connected():
                raise
        return await self._rerun(operation)

    async def subscribe(
        self,
        open_subscription: Callable[[Client[TransportT]], Awaitable[EventStream]],
    ) -> AsyncGenerator[EventOccurrence]:
        """Open a subscription on a connected client and return its occurrences.

        Opening runs through `call`, so a dead client is replaced first and the
        open is bounded as any call. Iterating ends when the subscription ends
        while its client is connected, and a failure of a connected client
        propagates.

        Raises:
            McpUnavailableError: No client could connect, or the new one died too.
            ServerLostError: Raised by the returned iteration when the client was
                lost, whether the subscription ended or failed.
        """
        clients: list[Client[TransportT]] = []

        async def opening(client: Client[TransportT]) -> EventStream:
            clients.append(client)
            return await open_subscription(client)

        subscription = await self.call(opening)
        return self._occurrences(clients[-1], subscription)

    @staticmethod
    async def _occurrences(
        client: Client[TransportT], subscription: EventStream
    ) -> AsyncGenerator[EventOccurrence]:
        """Yield the occurrences; end with `ServerLostError` if the client is lost.

        A lost server usually just ends the subscription. It can also fail a
        second subscription that reconnects on the closed session.
        """
        try:
            async with aclosing(aiter(subscription)) as occurrences:
                async for occurrence in occurrences:
                    yield occurrence
        except Exception as error:
            if client.is_connected():
                raise
            raise ServerLostError(subscription.cursor) from error
        if not client.is_connected():
            raise ServerLostError(subscription.cursor)

    async def aclose(self) -> None:
        """Stop reconnecting and close the client, even one whose server is gone."""
        if self._reconnecting is not None:
            _ = self._reconnecting.cancel()
            await _settle(self._reconnecting)
        await self._close_client()

    async def _close_client(self) -> None:
        """Close the client, whose server may be gone.

        `suppress` also removes these errors from an exception group.
        """
        stack, self._stack = self._stack, AsyncExitStack()
        self._client = None
        with suppress(*CONNECTION_ERRORS):
            await stack.aclose()

    async def _rerun[ResultT](
        self, operation: Callable[[Client[TransportT]], Awaitable[ResultT]]
    ) -> ResultT:
        client = await self._live_client()
        try:
            return await operation(client)
        except ToolError:
            raise
        except Exception as error:
            if client.is_connected():
                raise
            if client is self._client:
                await self._mark_lost()
            raise McpUnavailableError from error

    async def _enter(
        self,
        connect: Callable[[], AbstractAsyncContextManager[Client[TransportT]]],
        retry_on: tuple[type[Exception], ...],
    ) -> Client[TransportT]:
        client = _connect_with_retry(
            connect, attempts=self._attempts, sleep=self._sleep, retry_on=retry_on
        )
        return await self._stack.enter_async_context(client)

    async def _live_client(self) -> Client[TransportT]:
        """The connected client, awaiting a reconnect when there is none.

        One reconnect runs per outage episode, whoever notices it first. A
        cancelled caller stops waiting; the reconnect goes on for the others.
        A reconnect cancelled meanwhile means the connection was closed.
        """
        if self._client is not None and self._client.is_connected():
            return self._client
        reconnecting = self._reconnecting
        if reconnecting is None or reconnecting.done():
            reconnecting = asyncio.create_task(self._reconnect())
            self._reconnecting = reconnecting
        await _settle(reconnecting)
        if reconnecting.cancelled():
            raise McpUnavailableError
        return reconnecting.result()

    async def _reconnect(self) -> Client[TransportT]:
        """Open a new client; a restarting server can also answer with an error."""
        await self._mark_lost()
        attempt = 0

        def counted() -> AbstractAsyncContextManager[Client[TransportT]]:
            nonlocal attempt
            attempt += 1
            return self._connect()

        retry_on = (RuntimeError, *CONNECTION_ERRORS)
        try:
            self._client = await self._enter(counted, retry_on)
        except ConnectionFailedError as error:
            raise McpUnavailableError from error
        logfire.info("MCP events connection reopened", attempt=attempt)
        return self._client

    async def _mark_lost(self) -> None:
        """Log the loss and close the client, once until the next reconnect."""
        if self._client is None:
            return
        logfire.warning("MCP events connection lost")
        await self._close_client()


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
