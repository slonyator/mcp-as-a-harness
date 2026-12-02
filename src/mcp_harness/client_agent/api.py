"""FastAPI application factory for the client agent."""

import asyncio
import contextlib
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
from mcp_harness.client_agent.listener import (
    CompletionResults,
    Following,
    start_listener,
    subscribe_from_now,
)
from mcp_harness.client_agent.routes import events_router, tasks_router
from mcp_harness.client_agent.stream_loss import expected_stream_loss
from mcp_harness.client_agent.streams import OpenStreams
from mcp_harness.client_agent.tasks import McpTasks


def _mcp_unavailable(_request: Request, _error: Exception) -> JSONResponse:
    body: dict[str, str] = {"detail": "MCP server unavailable"}
    return JSONResponse(body, status.HTTP_503_SERVICE_UNAVAILABLE)


async def _follow_from_now[TransportT: ClientTransport](
    client: Client[TransportT],
) -> Following[TransportT]:
    return Following(client, await subscribe_from_now(client))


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
    The lifespan also runs the listener that records task completions.
    Closing `streams` ends the app's open event streams.
    """
    open_streams = streams or OpenStreams()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[AppState]:
        agent = create_agent(server, model)
        with expected_stream_loss():
            async with (
                open_events_connection(connect, attempts=attempts) as events,
                agent,
            ):
                results = CompletionResults()
                # Subscribed before startup ends: no later completion is missed.
                following = await events.call(_follow_from_now)
                listener = start_listener(events, following, results)
                try:
                    tasks = McpTasks(events, results)
                    yield {"agent": agent, "tasks": tasks, "streams": open_streams}
                finally:
                    # Stopped while the connection it uses is still open. A listener
                    # that already failed was handled then, and is not awaited.
                    if listener.cancel():
                        with contextlib.suppress(asyncio.CancelledError):
                            await listener

    app = FastAPI(title="MCP Harness client agent", lifespan=lifespan)
    app.add_exception_handler(McpUnavailableError, _mcp_unavailable)
    app.include_router(tasks_router)
    app.include_router(events_router)
    return app
