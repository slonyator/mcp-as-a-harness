"""Initial MCP connection with bounded retries."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from typing import Final

from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp_events import EventsClientExtension

RETRY_INTERVAL_SECONDS: Final = 1.0

type HttpClient = Client[StreamableHttpTransport]
type Sleep = Callable[[float], Awaitable[None]]


class ConnectionFailedError(Exception):
    """The MCP server stayed unreachable for every allowed attempt."""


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
