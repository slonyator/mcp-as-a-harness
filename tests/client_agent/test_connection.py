from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

import pytest
from fastmcp.client.transports import FastMCPTransport

from mcp_harness.client_agent.connection import (
    ConnectionFailedError,
    connect_with_retry,
    open_client,
)
from mcp_harness.contract import TOOL_NAMES
from mcp_harness.mcp_server import create_server
from tests.conftest import InMemoryClient, connect

pytestmark = pytest.mark.asyncio


def _flaky(
    failures: int, attempts: list[int]
) -> Callable[[], AbstractAsyncContextManager[InMemoryClient]]:
    server = create_server()

    @asynccontextmanager
    async def connector() -> AsyncGenerator[InMemoryClient]:
        attempts.append(len(attempts) + 1)
        if len(attempts) <= failures:
            msg = "Client failed to connect: All connection attempts failed"
            raise RuntimeError(msg)
        async with connect(server) as client:
            yield client

    return connector


async def test_gives_up_after_configured_attempts() -> None:
    attempts: list[int] = []
    sleeps: list[float] = []

    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)

    with pytest.raises(ConnectionFailedError, match="after 3 attempts"):
        async with connect_with_retry(_flaky(99, attempts), attempts=3, sleep=sleep):
            pytest.fail("connected unexpectedly")
    assert attempts == [1, 2, 3]
    assert sleeps == [1.0, 1.0]


async def test_proceeds_once_a_connection_succeeds() -> None:
    attempts: list[int] = []
    sleeps: list[float] = []

    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)

    async with connect_with_retry(
        _flaky(2, attempts), attempts=20, sleep=sleep
    ) as client:
        tools = await client.list_tools()
    assert tools
    assert attempts == [1, 2, 3]
    assert sleeps == [1.0, 1.0]


async def test_open_client_uses_streamable_http_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = create_server()
    urls: list[str] = []

    def transport(url: str) -> FastMCPTransport:
        urls.append(url)
        return FastMCPTransport(server)

    monkeypatch.setattr(
        "mcp_harness.client_agent.connection.StreamableHttpTransport", transport
    )
    async with open_client("http://mcp-server:8000/mcp") as client:
        tools = await client.list_tools()
    assert urls == ["http://mcp-server:8000/mcp"]
    assert {tool.name for tool in tools} == TOOL_NAMES
