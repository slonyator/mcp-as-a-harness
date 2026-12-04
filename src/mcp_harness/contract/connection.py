"""One MCP session that is replaced when it is lost."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack, suppress
from types import TracebackType
from typing import Final, Self, final

import httpx2
import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport, StreamableHttpTransport
from fastmcp.exceptions import ToolError
from mcp import MCPError
from mcp.client.extension import ClientExtension

RETRY_INTERVAL_SECONDS: Final = 1.0

PROTOCOL_ERROR: Final[type[Exception]] = MCPError
"""What a request raises for an error response, a timeout or a closed connection.

The MCP SDK's protocol error, as a type the strict modules can name.
"""

type Sleep = Callable[[float], Awaitable[None]]

LOST_ERRORS: Final = (
    RuntimeError,
    httpx2.TransportError,
    httpx2.HTTPStatusError,
    PROTOCOL_ERROR,
)
"""What a client raises when it connects to, or leaves, a server that is gone."""


class UnavailableError(Exception):
    """The MCP server stayed unreachable for every allowed attempt."""


@final
class Session[TransportT: ClientTransport]:
    """The client of one MCP server, replaced by a fresh one after it was lost.

    A client that lost its server never recovers, so the next call reconnects.
    """

    def __init__(
        self,
        connect: Callable[[], Client[TransportT]],
        *,
        attempts: int,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        """Connect with `connect`, trying up to `attempts` times each round."""
        self._connect = connect
        self._attempts = attempts
        self._sleep = sleep
        self._stack = AsyncExitStack()
        self._client: Client[TransportT] | None = None
        self._reconnecting: asyncio.Task[Client[TransportT]] | None = None

    @staticmethod
    def http(url: str, *extensions: ClientExtension) -> Client[StreamableHttpTransport]:
        """Build a Streamable HTTP client with `extensions`; it is not connected."""
        return Client(StreamableHttpTransport(url), extensions=extensions)

    async def __aenter__(self) -> Self:
        """Make the first connection.

        Raises:
            UnavailableError: No attempt connected.
        """
        self._client, _attempt = await self._enter()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the session."""
        await self.aclose()

    async def aclose(self) -> None:
        """Stop reconnecting and close the client, even one whose server is gone."""
        if self._reconnecting is not None:
            _ = self._reconnecting.cancel()
            await self._settle(self._reconnecting)
        await self._close_client()

    async def call[ResultT](
        self, operation: Callable[[Client[TransportT]], Awaitable[ResultT]]
    ) -> ResultT:
        """Run `operation` on a connected client, replacing a lost one first.

        An operation that loses its client runs once more on a new one. A
        `ToolError` is the server's answer and passes through, as does any error
        raised while the client stays connected.

        Raises:
            UnavailableError: No client could connect, or the new one was lost too.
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
            raise UnavailableError from error

    @staticmethod
    async def _settle[ResultT](task: asyncio.Task[ResultT]) -> None:
        """Wait until `task` is done, without raising its error or cancelling it."""
        _done, _pending = await asyncio.wait([task])

    async def _close_client(self) -> None:
        """Close the client, whose server may be gone.

        `suppress` also removes these errors from an exception group.
        """
        stack, self._stack = self._stack, AsyncExitStack()
        self._client = None
        with suppress(*LOST_ERRORS):
            await stack.aclose()

    async def _enter(self) -> tuple[Client[TransportT], int]:
        """Connect until it succeeds; return the client and its attempt.

        `suppress` also removes the connection errors from an exception group.

        Raises:
            UnavailableError: Every allowed attempt failed.
        """
        for attempt in range(1, self._attempts + 1):
            with suppress(*LOST_ERRORS):
                client = await self._stack.enter_async_context(self._connect())
                return client, attempt
            if attempt < self._attempts:
                await self._sleep(RETRY_INTERVAL_SECONDS)
        msg = f"could not connect to the MCP server after {self._attempts} attempts"
        raise UnavailableError(msg)

    async def _live_client(self) -> Client[TransportT]:
        """The connected client, awaiting a reconnect when there is none.

        One reconnect runs per outage episode, whoever notices it first. A
        cancelled caller stops waiting; the reconnect goes on for the others.
        A reconnect cancelled meanwhile means the session was closed.
        """
        if self._client is not None and self._client.is_connected():
            return self._client
        reconnecting = self._reconnecting
        if reconnecting is None or reconnecting.done():
            reconnecting = asyncio.create_task(self._reconnect())
            self._reconnecting = reconnecting
        await self._settle(reconnecting)
        if reconnecting.cancelled():
            raise UnavailableError
        return reconnecting.result()

    async def _reconnect(self) -> Client[TransportT]:
        """Open a new client in place of the lost one."""
        await self._mark_lost()
        self._client, attempt = await self._enter()
        logfire.info("MCP events connection reopened", attempt=attempt)
        return self._client

    async def _mark_lost(self) -> None:
        """Log the loss and close the client, once until the next reconnect."""
        if self._client is None:
            return
        logfire.warning("MCP events connection lost")
        await self._close_client()
