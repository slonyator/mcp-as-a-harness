"""Bounded retries of the initial MCP connection."""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Final, final

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport, StreamableHttpTransport
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension


class UnreachableError(RuntimeError):
    """Every attempt to connect to the MCP server failed."""


@final
class Connection[TransportT: ClientTransport]:
    """The first connection to the MCP server, retried a bounded number of times."""

    RETRY_DELAY_SECONDS: Final = 1.0

    def __init__(
        self, connect: Callable[[], Client[TransportT]], *, attempts: int
    ) -> None:
        """Connect with `connect`, trying up to `attempts` times."""
        self._connect = connect
        self._attempts = attempts

    @staticmethod
    def http(url: str) -> Client[StreamableHttpTransport]:
        """Build an HTTP MCP client with the Events and Skills extensions."""
        extensions = [EventsClientExtension(), SkillsClientExtension()]
        return Client(StreamableHttpTransport(url), extensions=extensions)

    async def run(self, body: Callable[[Client[TransportT]], Awaitable[None]]) -> None:
        """Connect with the bounded retries, then run `body` in the session."""
        for attempt in range(1, self._attempts + 1):
            if await self._session(self._connect(), body):
                return
            logfire.warning(
                "connection attempt {attempt} of {attempts} failed",
                attempt=attempt,
                attempts=self._attempts,
            )
            if attempt < self._attempts:
                await asyncio.sleep(self.RETRY_DELAY_SECONDS)
        msg = f"could not connect to the MCP server after {self._attempts} attempts"
        raise UnreachableError(msg)

    @staticmethod
    async def _session(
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
