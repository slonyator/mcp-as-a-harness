"""FastAPI application factory for the client agent."""

from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from pydantic_ai.mcp import MCPToolsetClient
from pydantic_ai.models import Model

from mcp_harness.client_agent.agent import AgentUnavailableError, create_agent
from mcp_harness.client_agent.completion_source import (
    CompletionSource,
    McpCompletionSource,
)
from mcp_harness.client_agent.completions import Completions, CompletionsStoppedError
from mcp_harness.client_agent.connection import (
    EventsConnection,
    McpUnavailableError,
    open_events_connection,
)
from mcp_harness.client_agent.dependencies import AppState
from mcp_harness.client_agent.routes import events_router, tasks_router
from mcp_harness.client_agent.stream_loss import expected_stream_loss


@dataclass(frozen=True, slots=True)
class CompletionWiring[TransportT: ClientTransport]:
    """The completions the app runs and how its source is built."""

    completions: Completions = field(default_factory=Completions)
    source: Callable[[EventsConnection[TransportT]], CompletionSource] = (
        McpCompletionSource
    )


def _completions_stopped(_request: Request, _error: Exception) -> JSONResponse:
    body: dict[str, str] = {"detail": "Completion listener stopped"}
    return JSONResponse(body, status.HTTP_503_SERVICE_UNAVAILABLE)


def _mcp_unavailable(_request: Request, _error: Exception) -> JSONResponse:
    body: dict[str, str] = {"detail": "MCP server unavailable"}
    return JSONResponse(body, status.HTTP_503_SERVICE_UNAVAILABLE)


def create_app[TransportT: ClientTransport](
    connect: Callable[[], AbstractAsyncContextManager[Client[TransportT]]],
    server: MCPToolsetClient,
    model: Model[object] | str,
    *,
    attempts: int,
    wiring: CompletionWiring[TransportT] | None = None,
) -> FastAPI:
    """Build the app; its lifespan connects the client, then enters the agent.

    The client is replaced when the MCP server goes away and a request needs it.
    The lifespan also runs the listener that records task completions.
    `wiring` is the composition root's choice of `Completions` and of the
    source that answers the app's questions about completions; closing its
    completions ends the app's open event streams.

    The listener subscribes before startup ends, so no later completion is
    missed. It stops while the connection it uses is still open; one that
    already failed was handled then, and is not awaited.
    """
    app_wiring = wiring or CompletionWiring()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[AppState]:
        agent = create_agent(server, model)
        with expected_stream_loss():
            async with (
                open_events_connection(connect, attempts=attempts) as events,
                agent,
            ):
                source = app_wiring.source(events)
                async with app_wiring.completions.running(source):
                    yield {
                        "agent": agent,
                        "source": source,
                        "completions": app_wiring.completions,
                    }

    app = FastAPI(title="MCP Harness client agent", lifespan=lifespan)
    app.add_exception_handler(McpUnavailableError, _mcp_unavailable)
    app.add_exception_handler(AgentUnavailableError, _mcp_unavailable)
    app.add_exception_handler(CompletionsStoppedError, _completions_stopped)
    app.include_router(tasks_router)
    app.include_router(events_router)
    return app
