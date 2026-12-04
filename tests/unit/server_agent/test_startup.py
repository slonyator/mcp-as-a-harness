"""Bounded retries of the initial MCP connection."""

from typing import final

import pytest
from fastmcp import Client
from fastmcp.client.transports import FastMCPTransport
from logfire.testing import CaptureLogfire

from mcp_harness.mcp_server import create_server
from mcp_harness.server_agent.startup import Connection, UnreachableError
from tests.conftest import InMemoryClient
from tests.spans import logs
from tests.support.unreachable import down_server


@final
class Connector:
    """Fails for the first `failures` calls, then connects to a real server."""

    def __init__(self, failures: int) -> None:
        self.calls = 0
        self.failures = failures

    def __call__(self) -> InMemoryClient:
        self.calls += 1
        if self.calls <= self.failures:
            server = down_server()
            return Client(FastMCPTransport(server))
        return Client(FastMCPTransport(create_server()))


@final
class Recorder:
    def __init__(self) -> None:
        self.bodies: list[InMemoryClient] = []

    async def body(self, client: InMemoryClient) -> None:
        assert client.is_connected()
        self.bodies.append(client)


@pytest.fixture(autouse=True)
def no_retry_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(Connection, "RETRY_DELAY_SECONDS", 0.0)


class TestRun:
    @pytest.mark.asyncio
    async def test_gives_up_after_attempts(self, capfire: CaptureLogfire) -> None:
        connector = Connector(failures=99)
        recorder = Recorder()
        with pytest.raises(UnreachableError, match="after 3 attempts"):
            await Connection(connector, attempts=3).run(recorder.body)
        assert connector.calls == 3
        assert recorder.bodies == []
        failed = logs(capfire, "connection attempt {attempt} of {attempts} failed")
        assert len(failed) == 3

    @pytest.mark.asyncio
    async def test_connects_on_second_attempt(self) -> None:
        connector = Connector(failures=1)
        recorder = Recorder()
        await Connection(connector, attempts=3).run(recorder.body)
        assert connector.calls == 2
        assert len(recorder.bodies) == 1

    @pytest.mark.asyncio
    async def test_does_not_retry_an_error_after_connecting(self) -> None:
        connector = Connector(failures=0)

        async def body(_client: InMemoryClient) -> None:
            msg = "consumer crashed"
            raise RuntimeError(msg)

        with pytest.raises(RuntimeError, match="consumer crashed"):
            await Connection(connector, attempts=3).run(body)
        assert connector.calls == 1


class TestHttp:
    def test_targets_the_url(self) -> None:
        client = Connection.http("http://mcp-server:8000/mcp")
        assert client.transport.url == "http://mcp-server:8000/mcp"
        assert not client.is_connected()
