"""Bounded retries of the initial MCP connection."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import final

import pytest
from fastmcp import Client, FastMCP
from fastmcp.client.transports import FastMCPTransport
from logfire.testing import CaptureLogfire

from mcp_harness.mcp_server import create_server
from mcp_harness.server_agent.connection import (
    ConnectionFailedError,
    run_connected,
)
from tests.conftest import InMemoryClient
from tests.spans import logs


@asynccontextmanager
async def refuse(server: FastMCP[None]) -> AsyncGenerator[None]:
    if server.name == "down":
        msg = "server down"
        raise OSError(msg)
    yield


@final
class Connector:
    """Fails for the first `failures` calls, then connects to a real server."""

    def __init__(self, failures: int) -> None:
        self.calls = 0
        self.failures = failures

    def __call__(self) -> InMemoryClient:
        self.calls += 1
        if self.calls <= self.failures:
            server: FastMCP[None] = FastMCP("down", lifespan=refuse)
            return Client(FastMCPTransport(server))
        return Client(FastMCPTransport(create_server()))


@final
class Recorder:
    def __init__(self) -> None:
        self.sleeps: list[float] = []
        self.bodies: list[InMemoryClient] = []

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)

    async def body(self, client: InMemoryClient) -> None:
        assert client.is_connected()
        self.bodies.append(client)


class TestRunConnected:
    @pytest.mark.asyncio
    async def test_gives_up_after_attempts(self, capfire: CaptureLogfire) -> None:
        connector = Connector(failures=99)
        recorder = Recorder()
        with pytest.raises(ConnectionFailedError, match="after 3 attempts"):
            await run_connected(
                connector, recorder.body, attempts=3, sleep=recorder.sleep
            )
        assert connector.calls == 3
        assert recorder.sleeps == [1.0, 1.0]
        assert recorder.bodies == []
        failed = logs(capfire, "connection attempt {attempt} of {attempts} failed")
        assert len(failed) == 3

    @pytest.mark.asyncio
    async def test_connects_on_second_attempt(self) -> None:
        connector = Connector(failures=1)
        recorder = Recorder()
        await run_connected(connector, recorder.body, attempts=3, sleep=recorder.sleep)
        assert connector.calls == 2
        assert recorder.sleeps == [1.0]
        assert len(recorder.bodies) == 1

    @pytest.mark.asyncio
    async def test_error_after_connecting_is_not_retried(self) -> None:
        connector = Connector(failures=0)
        recorder = Recorder()

        async def body(_client: InMemoryClient) -> None:
            msg = "consumer crashed"
            raise RuntimeError(msg)

        with pytest.raises(RuntimeError, match="consumer crashed"):
            await run_connected(connector, body, attempts=3, sleep=recorder.sleep)
        assert connector.calls == 1
        assert recorder.sleeps == []
