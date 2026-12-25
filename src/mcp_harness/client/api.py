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
from mcp_harness.client.agent import Agent
from mcp_harness.client.broadcast import Subscribers
from mcp_harness.client.coordination import Coordinator
from mcp_harness.client.dependencies import HealthCheck, State
from mcp_harness.client.gateway import TaskServer
from mcp_harness.client.routes import Events, Health, Tasks
from mcp_harness.contract import (
    ANALYZE_TEXT,
    HEALTH_PATH,
    TRANSLATE_TEXT,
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
    telemetry.Outcome(name="tools/list", code="-32001"),
    telemetry.Outcome(name="tools/list", code="-32000"),
    telemetry.Outcome(name="MCP send tools/list", raised=(TimeoutError,)),
    telemetry.Outcome(name="tools/call", code="-32001"),
    telemetry.Outcome(name="tools/call", code="-32000"),
    telemetry.Outcome(
        name=f"MCP send tools/call {ANALYZE_TEXT}", raised=(TimeoutError,)
    ),
    telemetry.Outcome(
        name=f"MCP send tools/call {TRANSLATE_TEXT}", raised=(TimeoutError,)
    ),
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

    def __init__(self, config: uvicorn.Config, subscribers: Subscribers) -> None:
        """Serve `config`; `subscribers` holds the app's open event streams."""
        super().__init__(config)
        self.subscribers = subscribers

    @override
    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        """End the event streams, then shut down as uvicorn does."""
        self.subscribers.close()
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
    The app's lifespan also runs the coordinator, whose waits follow every started task;
    closing the subscribers ends the app's open event streams.
    """

    def __init__[ClientT](
        self,
        connect: Callable[[], AbstractAsyncContextManager[Client[TransportT]]],
        health: HealthCheck,
        model: Model[ClientT] | str,
        *,
        attempts: int,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        """Connect with `connect`, up to `attempts` times, and run `model`.

        `health` probes the MCP server for the health route.

        `sleep` is the pause between polls of a started task.
        """
        self.connect = connect
        self.health = health
        self.agent: Callable[[TaskServer], Agent] = lambda server: Agent(model, server)
        self.attempts = attempts
        self.sleep = sleep
        self.subscribers = Subscribers()

    def build(self) -> FastAPI:
        """Build the app; its lifespan connects the client and runs the coordinator."""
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
        _Server(config, self.subscribers).run()

    @asynccontextmanager
    async def _lifespan(self, _app: FastAPI) -> AsyncGenerator[State]:
        """Connect the client and run the coordinator.

        The waits end while the connection they use is still open; one that
        already failed was recorded on its span, and is not awaited.
        """
        with telemetry.ExpectedOutcomes(EXPECTED_OUTCOMES):
            async with Session(self.connect, attempts=self.attempts) as session:
                task_server = TaskServer(session, sleep=self.sleep)
                coordinator = Coordinator(
                    task_server, self.agent(task_server), self.subscribers
                )
                async with coordinator.running():
                    logfire.info("client agent connected")
                    yield {
                        "coordinator": coordinator,
                        "health": self.health,
                        "subscribers": self.subscribers,
                    }
            logfire.info("client agent disconnected")

    @staticmethod
    def _mcp_unavailable(_request: Request, _error: Exception) -> JSONResponse:
        body: dict[str, str] = {"detail": "MCP server unavailable"}
        return JSONResponse(body, status.HTTP_503_SERVICE_UNAVAILABLE)
