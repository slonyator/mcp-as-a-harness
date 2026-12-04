"""An in-memory MCP server whose sessions really die, as a stopped HTTP server's do."""

import asyncio
import contextlib
from collections.abc import AsyncGenerator
from typing import Final, Unpack, final, override

import anyio
import httpx2
from fastmcp import Client, FastMCP
from fastmcp.client.transports import FastMCPTransport
from fastmcp.client.transports.base import SessionKwargs, TransportOptions
from fastmcp.client.transports.memory import _enter_server_lifespan, _lowlevel_of
from fastmcp_events import EventsClientExtension
from mcp import ClientSession
from mcp.shared.memory import create_client_server_memory_streams

from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, InMemoryClient

POLL_SECONDS: Final = 0.01


@final
class Mortal(FastMCPTransport):
    """An in-memory transport whose session ends with a connection error on `kill`."""

    def __init__(self, server: FastMCP[None]) -> None:
        super().__init__(server)
        self.killed = anyio.Event()
        self.refuse = False

    @override
    @contextlib.asynccontextmanager
    async def connect_session(
        self,
        *,
        transport_options: TransportOptions | None = None,
        **session_kwargs: Unpack[SessionKwargs],
    ) -> AsyncGenerator[ClientSession]:
        if self.refuse:
            msg = "All connection attempts failed"
            raise httpx2.ConnectError(msg)
        options = transport_options or TransportOptions()
        lowlevel = _lowlevel_of(self.server)
        async with (
            create_client_server_memory_streams() as (client_streams, server_streams),
            _enter_server_lifespan(server=self.server),
            anyio.create_task_group() as group,
        ):
            client_read, client_write = client_streams
            server_read, server_write = server_streams

            async def serve() -> None:
                with anyio.CancelScope() as scope:
                    group.start_soon(self.cancel_on_kill, scope)
                    await lowlevel.run(
                        server_read,
                        server_write,
                        lowlevel.create_initialization_options(),
                    )
                await server_write.aclose()
                await server_read.aclose()
                msg = "server gone"
                raise httpx2.ConnectError(msg)

            group.start_soon(serve)
            try:
                async with options.session_class(
                    read_stream=client_read,
                    write_stream=client_write,
                    **session_kwargs,
                ) as session:
                    yield session
            finally:
                group.cancel_scope.cancel()

    async def cancel_on_kill(self, scope: anyio.CancelScope) -> None:
        await self.killed.wait()
        scope.cancel()


@final
class Outage:
    """One MCP server, reached by clients that `kill` ends and `down` refuses."""

    def __init__(self, server: FastMCP[None] | None = None) -> None:
        self.server = server or create_server()
        self.down = False
        self.clients: list[InMemoryClient] = []
        self.transports: list[Mortal] = []

    def connect(self) -> Client[Mortal]:
        """A new client; connecting raises while the server is `down`."""
        transport = Mortal(self.server)
        transport.refuse = self.down
        self.transports.append(transport)
        return Client(transport, extensions=[EventsClientExtension()])

    async def kill(self, client: Client[Mortal]) -> None:
        """End the session of `client` and wait until it notices."""
        client_transport = client.transport
        client_transport.killed.set()
        for _ in range(int(EVENT_TIMEOUT / POLL_SECONDS)):
            if not client.is_connected():
                return
            await asyncio.sleep(POLL_SECONDS)
        msg = "the client never noticed its server die"
        raise AssertionError(msg)
