"""A real Streamable HTTP MCP server on loopback that a test can restart."""

import asyncio
import logging
from types import TracebackType
from typing import Final, Self, final, override

import pytest
import uvicorn
from fastmcp import FastMCP
from starlette.applications import Starlette
from starlette.middleware import Middleware

from mcp_harness import telemetry
from mcp_harness.mcp_server import Instance
from mcp_harness.mcp_server import __main__ as entry
from tests.conftest import EVENT_TIMEOUT
from tests.support.asgi import ASGIApp
from tests.support.ports import free_port
from tests.support.unreachable import Unanswered

STARTUP_POLLS: Final = 500
STARTUP_POLL_SECONDS: Final = 0.01
GRACE_SECONDS: Final = 2
WAITING: Final = "Waiting for"


@final
class Waiting(logging.Handler):
    """Set `reached` once the server logs that it waits for requests in flight."""

    def __init__(self) -> None:
        super().__init__()
        self.reached = asyncio.Event()

    @override
    def emit(self, record: logging.LogRecord) -> None:
        if record.getMessage().startswith(WAITING):
            self.reached.set()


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
            app or Instance.create().http_app(path="/mcp"),
            host="127.0.0.1",
            port=self._port,
            log_config=None,
            timeout_graceful_shutdown=0,
        )
        server = uvicorn.Server(config)
        serving = asyncio.create_task(server.serve())
        self._running = (server, serving)
        await wait_until_started(server)

    async def drain(self, grace: int = GRACE_SECONDS) -> None:
        """Begin a stop as a signal does; return once it waits for requests in flight.

        A request still pending `grace` seconds later is cancelled, as the
        deployed server cancels it after its own grace period.
        """
        if self._running is None:
            return
        server = self._running[0]
        waiting = Waiting()
        logger = logging.getLogger("uvicorn.error")
        level = logger.level
        logger.addHandler(waiting)
        logger.setLevel(logging.INFO)
        try:
            server.config.timeout_graceful_shutdown = grace
            server.should_exit = True
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await waiting.reached.wait()
        finally:
            logger.removeHandler(waiting)
            logger.setLevel(level)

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


def holding_app() -> tuple[Unanswered, Starlette]:
    """A new MCP server's app, and the middleware that can hold its requests."""
    held = Unanswered()
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    server.add_middleware(held)
    return held, server.http_app(path="/mcp")


async def serve_holding(mcp: RestartableMcpServer) -> Unanswered:
    """Serve a new MCP server whose requests `held` can hold without answering."""
    held, app = holding_app()
    await mcp.stop()
    await mcp.start(app)
    return held


def entry_point_app(monkeypatch: pytest.MonkeyPatch) -> Starlette:
    """The HTTP app the MCP server's entry point serves, with its own layers."""
    launched: list[tuple[FastMCP[None], str, list[Middleware]]] = []

    def run(
        self: FastMCP[None],
        transport: str,
        *,
        host: str,
        port: int,
        path: str,
        middleware: list[Middleware],
    ) -> None:
        del transport, host, port
        launched.append((self, path, middleware))

    def configure(_service: telemetry.Service) -> None:
        return None

    monkeypatch.setattr("mcp_harness.telemetry.Service.configure", configure)
    monkeypatch.setattr("fastmcp.FastMCP.run", run)
    entry.main()
    [(server, path, layers)] = launched
    return server.http_app(path=path, middleware=layers)
