"""FastAPI application factory for the client agent."""

from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

from fastapi import FastAPI
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from pydantic_ai.mcp import MCPToolsetClient
from pydantic_ai.models import Model

from mcp_harness.client_agent.agent import create_agent
from mcp_harness.client_agent.connection import connect_with_retry
from mcp_harness.client_agent.dependencies import AppState
from mcp_harness.client_agent.routes import events_router, tasks_router
from mcp_harness.client_agent.streams import OpenStreams
from mcp_harness.client_agent.tasks import McpTasks


def create_app[TransportT: ClientTransport](
    connect: Callable[[], AbstractAsyncContextManager[Client[TransportT]]],
    server: MCPToolsetClient,
    model: Model[object] | str,
    *,
    attempts: int,
    streams: OpenStreams | None = None,
) -> FastAPI:
    """Build the app; its lifespan connects the client, then enters the agent.

    Closing `streams` ends the app's open event streams.
    """
    open_streams = streams or OpenStreams()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[AppState]:
        agent = create_agent(server, model)
        async with connect_with_retry(connect, attempts=attempts) as client, agent:
            yield {"agent": agent, "tasks": McpTasks(client), "streams": open_streams}

    app = FastAPI(title="MCP Harness client agent", lifespan=lifespan)
    app.include_router(tasks_router)
    app.include_router(events_router)
    return app
