"""Bounded retries of the initial MCP connection."""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Final

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport

RETRY_DELAY_SECONDS: Final = 1.0

type Sleep = Callable[[float], Awaitable[None]]


class ConnectionFailedError(RuntimeError):
    """Every attempt to connect to the MCP server failed."""


async def _session[TransportT: ClientTransport](
    client: Client[TransportT],
    body: Callable[[Client[TransportT]], Awaitable[None]],
) -> bool:
    """Run `body` in a session; False if the session never opened."""
    connected = False
    try:
        async with client:
            connected = True
            await body(client)
    except RuntimeError:
        if connected:
            raise
        return False
    return True


async def run_connected[TransportT: ClientTransport](
    connect: Callable[[], Client[TransportT]],
    body: Callable[[Client[TransportT]], Awaitable[None]],
    *,
    attempts: int,
    sleep: Sleep = asyncio.sleep,
) -> None:
    """Connect with up to `attempts` tries one second apart, then run `body`."""
    for attempt in range(1, attempts + 1):
        if await _session(connect(), body):
            return
        logfire.warning(
            "connection attempt {attempt} of {attempts} failed",
            attempt=attempt,
            attempts=attempts,
        )
        if attempt < attempts:
            await sleep(RETRY_DELAY_SECONDS)
    msg = f"could not connect to the MCP server after {attempts} attempts"
    raise ConnectionFailedError(msg)
