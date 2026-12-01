"""FastAPI application factory for the client agent."""

from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from pydantic_ai.mcp import MCPToolsetClient
from pydantic_ai.models import Model

from mcp_harness.client_agent.agent import create_agent
from mcp_harness.client_agent.connection import (
    McpUnavailableError,
    open_events_connection,
)
from mcp_harness.client_agent.dependencies import AppState
from mcp_harness.client_agent.routes import events_router, tasks_router
from mcp_harness.client_agent.streams import OpenStreams
from mcp_harness.client_agent.tasks import McpTasks


def _mcp_unavailable(_request: Request, _error: Exception) -> JSONResponse:
    body: dict[str, str] = {"detail": "MCP server unavailable"}
    return JSONResponse(body, status.HTTP_503_SERVICE_UNAVAILABLE)


def create_app[TransportT: ClientTransport](
    connect: Callable[[], AbstractAsyncContextManager[Client[TransportT]]],
    server: MCPToolsetClient,
    model: Model[object] | str,
    *,
    attempts: int,
    streams: OpenStreams | None = None,
) -> FastAPI:
    """Build the app; its lifespan connects the client, then enters the agent.

    The client is replaced when the MCP server goes away and a request needs it.
    Closing `streams` ends the app's open event streams.
    """
    open_streams = streams or OpenStreams()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[AppState]:
        agent = create_agent(server, model)
        async with open_events_connection(connect, attempts=attempts) as events, agent:
            yield {"agent": agent, "tasks": McpTasks(events), "streams": open_streams}

    app = FastAPI(title="MCP Harness client agent", lifespan=lifespan)
    app.add_exception_handler(McpUnavailableError, _mcp_unavailable)
    app.include_router(tasks_router)
    app.include_router(events_router)
    return app
