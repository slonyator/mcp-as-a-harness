"""The client agent application: its FastAPI app and the server that runs it."""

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
from pydantic_ai.mcp import MCPToolsetClient
from pydantic_ai.models import Model

from mcp_harness import telemetry
from mcp_harness.client.broadcast import Listener, StoppedError
from mcp_harness.client.dependencies import State
from mcp_harness.client.gateway import TaskServer
from mcp_harness.client.routes import Events, Tasks
from mcp_harness.client.tasks import Agent
from mcp_harness.contract import Session, UnavailableError

EXPECTED_OUTCOMES: Final = (telemetry.Outcome("events/stream", "-32000"),)
"""A server restart closes the completion stream; the listener reconnects."""
SHUTDOWN_TIMEOUT_SECONDS: Final = 5
"""The server ends the event streams itself; this bounds any other request."""


@final
class _Server(uvicorn.Server):
    """A uvicorn server that ends the open event streams when it shuts down.

    uvicorn waits for open requests before it tells the app to shut down, and an
    event stream never finishes on its own. Left open, it would be cancelled
    when the graceful timeout expires.
    """

    def __init__(self, config: uvicorn.Config, listener: Listener) -> None:
        """Serve `config`; `listener` holds the app's open event streams."""
        super().__init__(config)
        self.listener = listener

    @override
    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        """End the event streams, then shut down as uvicorn does."""
        self.listener.close()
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
    The app's lifespan also runs the listener that records task completions;
    closing the listener ends the app's open event streams.
    """

    def __init__[ClientT](
        self,
        connect: Callable[[], AbstractAsyncContextManager[Client[TransportT]]],
        url: MCPToolsetClient,
        model: Model[ClientT] | str,
        *,
        attempts: int,
        listener: Listener | None = None,
    ) -> None:
        """Connect with `connect`, up to `attempts` times, and run `model`."""
        self.connect = connect
        self.agent: Callable[[], Agent] = lambda: Agent(url, model)
        self.attempts = attempts
        self.listener = listener or Listener()

    def build(self) -> FastAPI:
        """Build the app; its lifespan connects the client, then enters the agent."""
        app = FastAPI(title="MCP Harness client agent", lifespan=self._lifespan)
        app.add_exception_handler(UnavailableError, self._mcp_unavailable)
        app.add_exception_handler(StoppedError, self._completions_stopped)
        app.include_router(Tasks.router)
        app.include_router(Events.router)
        return app

    def serve(self, host: str, port: int) -> None:
        """Serve the instrumented app until stopped by a signal."""
        app = self.build()
        _ = logfire.instrument_fastapi(app)
        config = uvicorn.Config(
            app,
            host=host,
            port=port,
            timeout_graceful_shutdown=SHUTDOWN_TIMEOUT_SECONDS,
        )
        _Server(config, self.listener).run()

    @asynccontextmanager
    async def _lifespan(self, _app: FastAPI) -> AsyncGenerator[State]:
        """Connect the client, enter the agent and run the listener.

        The listener subscribes before startup ends, so no later completion is
        missed. It stops while the connection it uses is still open; one that
        already failed was handled then, and is not awaited.
        """
        agent = self.agent()
        with telemetry.ExpectedOutcomes(EXPECTED_OUTCOMES):
            async with (
                Session(self.connect, attempts=self.attempts) as session,
                agent,
            ):
                task_server = TaskServer(session)
                async with self.listener.running(task_server):
                    yield {
                        "agent": agent,
                        "server": task_server,
                        "listener": self.listener,
                    }

    @staticmethod
    def _completions_stopped(_request: Request, _error: Exception) -> JSONResponse:
        body: dict[str, str] = {"detail": "Completion listener stopped"}
        return JSONResponse(body, status.HTTP_503_SERVICE_UNAVAILABLE)

    @staticmethod
    def _mcp_unavailable(_request: Request, _error: Exception) -> JSONResponse:
        body: dict[str, str] = {"detail": "MCP server unavailable"}
        return JSONResponse(body, status.HTTP_503_SERVICE_UNAVAILABLE)
