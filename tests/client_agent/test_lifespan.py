from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager

import pytest
from fastmcp import FastMCP

from mcp_harness.client_agent.api import create_app
from mcp_harness.client_agent.connection import ConnectionFailedError
from mcp_harness.mcp_server import create_server
from tests.client_agent.asgi import serving
from tests.conftest import InMemoryClient, connect

pytestmark = pytest.mark.asyncio


def _recording_server(events: list[str]) -> FastMCP[None]:
    """An MCP server that records each session opened on it while it is idle."""

    @asynccontextmanager
    async def lifespan(_server: FastMCP[None]) -> AsyncGenerator[None]:
        events.append("agent session opened")
        yield
        events.append("agent session closed")

    server: FastMCP[None] = FastMCP("agent-target", lifespan=lifespan)
    server.mount(create_server())
    return server


async def test_startup_connects_events_client_then_holds_one_agent_session() -> None:
    events: list[str] = []

    def events_connect() -> AbstractAsyncContextManager[InMemoryClient]:
        events.append("events client connect")
        return connect(create_server())

    server = _recording_server(events)
    app = create_app(events_connect, server, "test", attempts=1)
    async with serving(app) as served:
        assert events == ["events client connect", "agent session opened"]
        for text in ("first", "second"):
            response = await served.post_task({"text": text})
            assert response.status_code == 201
    assert events == [
        "events client connect",
        "agent session opened",
        "agent session closed",
    ]


async def test_startup_fails_after_the_allowed_attempts() -> None:
    events: list[str] = []

    def unreachable() -> AbstractAsyncContextManager[InMemoryClient]:
        events.append("events client connect")
        msg = "Client failed to connect: All connection attempts failed"
        raise RuntimeError(msg)

    app = create_app(unreachable, _recording_server(events), "test", attempts=2)
    with pytest.raises(ConnectionFailedError, match="after 2 attempts"):
        async with serving(app):
            pytest.fail("started unexpectedly")
    assert events == ["events client connect", "events client connect"]
