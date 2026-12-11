"""A real Streamable HTTP MCP server on loopback that a test can restart."""

import asyncio
from types import TracebackType
from typing import Final, Self, final

import uvicorn
from starlette.applications import Starlette

from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT
from tests.e2e.stack import free_port
from tests.support.asgi import ASGIApp

STARTUP_POLLS: Final = 500
STARTUP_POLL_SECONDS: Final = 0.01


async def wait_until_started(server: uvicorn.Server) -> None:
    for _ in range(STARTUP_POLLS):
        if server.started:
            return
        await asyncio.sleep(STARTUP_POLL_SECONDS)
    msg = "the MCP server never started"
    raise AssertionError(msg)


@final
class RestartableMcpServer:
    """One URL, served by a fresh MCP server after every `start()`."""

    def __init__(self) -> None:
        """Pick a free loopback port; nothing listens on it yet."""
        self._port = free_port()
        self._running: tuple[uvicorn.Server, asyncio.Task[None]] | None = None
        self.url = f"http://127.0.0.1:{self._port}/mcp"

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(
        self,
        _type: type[BaseException] | None,
        _error: BaseException | None,
        _traceback: TracebackType | None,
    ) -> None:
        await self.stop()

    async def start(self, app: Starlette | ASGIApp | None = None) -> None:
        """Serve `app`, by default a new MCP server that knows no earlier task."""
        config = uvicorn.Config(
            app or create_server().http_app(path="/mcp"),
            host="127.0.0.1",
            port=self._port,
            log_config=None,
            timeout_graceful_shutdown=0,
        )
        server = uvicorn.Server(config)
        serving = asyncio.create_task(server.serve())
        self._running = (server, serving)
        await wait_until_started(server)

    async def stop(self) -> None:
        """Cut every connection and stop listening, if running."""
        if self._running is None:
            return
        server, serving = self._running
        self._running = None
        server.should_exit = True
        server.force_exit = True
        async with asyncio.timeout(EVENT_TIMEOUT):
            await serving
