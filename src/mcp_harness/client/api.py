"""The client agent application: its FastAPI app and the server that runs it."""

import asyncio
import contextlib
import signal
import socket
from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from types import FrameType
from typing import Final, final, override

import logfire
import uvicorn
from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from pydantic_ai.models import Model

from mcp_harness import telemetry
from mcp_harness.client.broadcast import Waits
from mcp_harness.client.coordination import Coordinator
from mcp_harness.client.dependencies import State
from mcp_harness.client.gateway import TaskServer
from mcp_harness.client.review import Reviewer
from mcp_harness.client.routes import Events, Health, Tasks
from mcp_harness.client.tasks import Launcher, Source
from mcp_harness.contract import (
    HEALTH_PATH,
    PROCESS_TASK,
    REVISE_TASK,
    Session,
    Sleep,
    UnavailableError,
)

EXPECTED_OUTCOMES: Final = (
    telemetry.Outcome("events/stream", "-32000"),
    *(
        outcome
        for method in ("tasks/get", "tasks/cancel")
        for outcome in (
            telemetry.Outcome(
                method=method, code="-32602", message=r"Task .+ not found"
            ),
            telemetry.Outcome(
                method=method, code="-32000", message="Connection closed"
            ),
            telemetry.Outcome(method=method, code="-32001"),
            telemetry.Outcome(name=f"MCP send {method}", raised=(TimeoutError,)),
        )
    ),
    telemetry.Outcome(method="tools/list", code="-32001"),
    telemetry.Outcome(method="tools/list", code="-32000"),
    telemetry.Outcome(name="MCP send tools/list", raised=(TimeoutError,)),
    telemetry.Outcome(name="tools/call", code="-32001"),
    telemetry.Outcome(name="tools/call", code="-32000"),
    telemetry.Outcome(
        name=f"MCP send tools/call {PROCESS_TASK}", raised=(TimeoutError,)
    ),
    telemetry.Outcome(
        name=f"MCP send tools/call {REVISE_TASK}", raised=(TimeoutError,)
    ),
    telemetry.Outcome(name=f"execute_tool {PROCESS_TASK}", raised=(UnavailableError,)),
    telemetry.Outcome(name="invoke_agent agent", raised=(UnavailableError,)),
    telemetry.Outcome(http_status=503),
)
"""A Task the server forgot, a closed connection and a request left unanswered.

Each of them is an outage the client agent follows through, not a failure. So
are a start or a tool listing the server lost or never answered, and every
request answered `503`.
"""
HEALTH_URL: Final = rf"^[^/]+://[^/]*{HEALTH_PATH}$"
"""The request URLs that Logfire leaves untraced: only the health route's."""
SHUTDOWN_TIMEOUT_SECONDS: Final = 5
"""The server ends the event streams itself; this bounds any other request."""


@final
class _Server(uvicorn.Server):
    """A uvicorn server that ends the open event streams when it shuts down.

    uvicorn waits for open requests before it tells the app to shut down, and an
    event stream never finishes on its own. Left open, it would be cancelled
    when the graceful timeout expires.
    """

    def __init__(self, config: uvicorn.Config, waits: Waits) -> None:
        """Serve `config`; `waits` holds the app's open event streams."""
        super().__init__(config)
        self.waits = waits

    @override
    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        """End the event streams, then shut down as uvicorn does."""
        self.waits.close()
        await super().shutdown(sockets)

    @override
    def run(self, sockets: list[socket.socket] | None = None) -> None:
        """Serve until stopped, and return even when a signal stopped the server.

        After shutting down, uvicorn raises that signal again. The default
        action for SIGTERM would end the process before the caller could flush
        telemetry; SIGINT would raise `KeyboardInterrupt`.
        """
        previous = signal.signal(signal.SIGTERM, self._already_handled)
        try:
            with contextlib.suppress(KeyboardInterrupt):
                super().run(sockets)
        finally:
            _ = signal.signal(signal.SIGTERM, previous)

    @staticmethod
    def _already_handled(_signum: int, _frame: FrameType | None) -> None:
        """Take the signal that uvicorn raises again once it has shut down."""


@final
class App[TransportT: ClientTransport]:
    """The client agent: builds its FastAPI app and serves it over HTTP.

    The client is replaced when the MCP server goes away and a request needs it.
    The app's lifespan also runs the waits that follow every started task;
    closing them ends the app's open event streams.
    """

    def __init__[ClientT](
        self,
        connect: Callable[[], AbstractAsyncContextManager[Client[TransportT]]],
        url: Source,
        model: Model[ClientT] | str,
        *,
        attempts: int,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        """Connect with `connect`, up to `attempts` times, and run `model`.

        `sleep` is the pause between polls of a started task.
        """
        self.connect = connect
        self.url = url
        self.launcher: Callable[[], Launcher] = lambda: Launcher(url, model)
        self.reviewer: Callable[[], Reviewer] = lambda: Reviewer(model)
        self.attempts = attempts
        self.sleep = sleep
        self.waits = Waits()

    def build(self) -> FastAPI:
        """Build the app; its lifespan connects the client, then builds the launcher."""
        app = FastAPI(title="MCP Harness client agent", lifespan=self._lifespan)
        app.add_exception_handler(UnavailableError, self._mcp_unavailable)
        app.include_router(Tasks.router)
        app.include_router(Events.router)
        app.include_router(Health.router)
        return app

    def serve(self, host: str, port: int) -> None:
        """Serve the instrumented app until stopped by a signal."""
        app = self.build()
        _ = logfire.instrument_fastapi(app, excluded_urls=HEALTH_URL)
        config = uvicorn.Config(
            app,
            host=host,
            port=port,
            timeout_graceful_shutdown=SHUTDOWN_TIMEOUT_SECONDS,
        )
        _Server(config, self.waits).run()

    @asynccontextmanager
    async def _lifespan(self, _app: FastAPI) -> AsyncGenerator[State]:
        """Connect the client and run the waits.

        The waits end while the connection they use is still open; one that
        already failed was recorded on its span, and is not awaited.
        """
        with telemetry.ExpectedOutcomes(EXPECTED_OUTCOMES):
            async with Session(self.connect, attempts=self.attempts) as session:
                task_server = TaskServer(session, sleep=self.sleep)
                coordinator = Coordinator(task_server, self.reviewer())
                async with self.waits.running(task_server, coordinator):
                    yield {
                        "launcher": self.launcher(),
                        "coordinator": coordinator,
                        "url": self.url,
                        "waits": self.waits,
                    }

    @staticmethod
    def _mcp_unavailable(_request: Request, _error: Exception) -> JSONResponse:
        body: dict[str, str] = {"detail": "MCP server unavailable"}
        return JSONResponse(body, status.HTTP_503_SERVICE_UNAVAILABLE)
