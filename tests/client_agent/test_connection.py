import asyncio
from collections.abc import AsyncGenerator, Callable, Collection
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Final, final

import httpx2
import pytest
from fastmcp.client.transports import FastMCPTransport
from fastmcp.exceptions import ToolError
from logfire.testing import CaptureLogfire

from mcp_harness.client_agent.connection import (
    ConnectionFailedError,
    McpUnavailableError,
    connect_with_retry,
    open_client,
    open_events_connection,
)
from mcp_harness.client_agent.mcp_errors import PROTOCOL_ERROR
from mcp_harness.contract import TOOL_NAMES
from mcp_harness.mcp_server import create_server
from tests.client_agent.support import INFO, LOST, REOPENED, WARN, connection_logs
from tests.conftest import EVENT_TIMEOUT, InMemoryClient, connect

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


def _disconnected() -> bool:
    return False


@final
class _Connector:
    """Scripted connect factory over in-memory clients that a test can kill.

    A killed client reports that it is disconnected, and leaving its context
    raises, as a client does whose server went away.
    """

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        failing: Collection[int] = (),
        error: Exception | None = None,
        exit_error: Exception | None = None,
    ) -> None:
        """Fail the connects numbered in `failing`, counted from 1."""
        unreachable = "Client failed to connect: All connection attempts failed"
        self._error = error or RuntimeError(unreachable)
        self._exit_error = exit_error or httpx2.ConnectError(
            "All connection attempts failed"
        )
        self.calls = 0
        self.clients: list[InMemoryClient] = []
        self._dead: list[InMemoryClient] = []
        self._failing = failing
        self._monkeypatch = monkeypatch
        self._server = create_server()

    @asynccontextmanager
    async def __call__(self) -> AsyncGenerator[InMemoryClient]:
        self.calls += 1
        if self.calls in self._failing:
            raise self._error
        async with connect(self._server) as client:
            self.clients.append(client)
            yield client
            if client in self._dead:
                raise self._exit_error

    def kill(self) -> None:
        """Make the latest client dead."""
        client = self.clients[-1]
        self._dead.append(client)
        self._monkeypatch.setattr(client, "is_connected", _disconnected)


async def _tool_names(client: InMemoryClient) -> set[str]:
    return {tool.name for tool in await client.list_tools()}


async def _ping(client: InMemoryClient) -> None:
    _ = await client.list_tools()


def _status_error() -> httpx2.HTTPStatusError:
    request = httpx2.Request("POST", "http://mcp-server:8000/mcp")
    response = httpx2.Response(503, request=request)
    return httpx2.HTTPStatusError("503", request=request, response=response)


# What connecting to, or leaving, a server that is not working can raise.
CONNECTION_FAILURES: Final = (
    pytest.param(PROTOCOL_ERROR(-32603, "Server returned an error"), id="protocol"),
    pytest.param(_status_error(), id="http status"),
    pytest.param(httpx2.ReadError("connection reset"), id="transport"),
    pytest.param(
        ExceptionGroup("connect failed", [httpx2.ReadError("connection reset")]),
        id="group",
    ),
)


@pytest.mark.parametrize("error", CONNECTION_FAILURES)
async def test_events_connection_closes_a_dead_client_without_raising(
    error: Exception, monkeypatch: pytest.MonkeyPatch
) -> None:
    connector = _Connector(monkeypatch, exit_error=error)
    async with open_events_connection(connector, attempts=1) as events:
        connector.kill()
        await events.aclose()
    assert connector.calls == 1


async def test_events_connection_reconnects_a_dead_client(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    connector = _Connector(monkeypatch, failing={2, 3})
    sleeps: list[float] = []

    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)

    async with open_events_connection(connector, attempts=5, sleep=sleep) as events:
        connector.kill()
        names = await events.call(_tool_names)
    assert names == TOOL_NAMES
    assert connector.calls == 1 + 3
    assert sleeps == [1.0, 1.0]
    assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 3)]


async def test_events_connection_gives_up_and_tries_again_on_the_next_call(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    connector = _Connector(monkeypatch, failing=range(2, 100))
    sleeps: list[float] = []

    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)

    async with open_events_connection(connector, attempts=3, sleep=sleep) as events:
        connector.kill()
        with pytest.raises(McpUnavailableError):
            await events.call(_ping)
        assert connector.calls == 1 + 3
        assert sleeps == [1.0, 1.0]
        with pytest.raises(McpUnavailableError):
            await events.call(_ping)
        assert connector.calls == 1 + 3 + 3
    assert connection_logs(capfire) == [(LOST, WARN, None)]


async def _same_client(client: InMemoryClient) -> InMemoryClient:
    return client


async def test_events_connection_shares_one_reconnect_between_concurrent_calls(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    connector = _Connector(monkeypatch)
    async with open_events_connection(connector, attempts=3) as events:
        connector.kill()
        first, second = await asyncio.gather(
            events.call(_same_client), events.call(_same_client)
        )
    assert connector.calls == 1 + 1
    assert first is second is connector.clients[-1]
    assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]


async def test_events_connection_gives_concurrent_calls_the_same_failure(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    connector = _Connector(monkeypatch, failing=range(2, 100))

    async def sleep(_seconds: float) -> None:
        await asyncio.sleep(0)

    async with open_events_connection(connector, attempts=3, sleep=sleep) as events:
        connector.kill()
        first, second = await asyncio.gather(
            events.call(_ping), events.call(_ping), return_exceptions=True
        )
    assert connector.calls == 1 + 3
    assert isinstance(first, McpUnavailableError)
    assert first is second
    assert connection_logs(capfire) == [(LOST, WARN, None)]


@final
class _HeldSleep:
    """A retry delay that lasts until the test releases it."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def __call__(self, _seconds: float) -> None:
        self.entered.set()
        _ = await self.release.wait()


async def test_events_connection_keeps_reconnecting_when_one_caller_is_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connector = _Connector(monkeypatch, failing={2})
    sleep = _HeldSleep()
    async with open_events_connection(connector, attempts=3, sleep=sleep) as events:
        connector.kill()
        leaving = asyncio.create_task(events.call(_same_client))
        staying = asyncio.create_task(events.call(_same_client))
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await sleep.entered.wait()
            _ = leaving.cancel()
            _done, _pending = await asyncio.wait([leaving])
            sleep.release.set()
            client = await staying
    assert leaving.cancelled()
    assert client is connector.clients[-1]
    assert connector.calls == 1 + 2


async def test_events_connection_close_stops_a_reconnect_in_progress(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connector = _Connector(monkeypatch, failing={2})
    sleep = _HeldSleep()
    async with open_events_connection(connector, attempts=3, sleep=sleep) as events:
        connector.kill()
        waiting = asyncio.create_task(events.call(_ping))
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await sleep.entered.wait()
            await events.aclose()
            sleep.release.set()
            with pytest.raises(McpUnavailableError):
                await waiting
    assert connector.calls == 2


@final
class _DyingOperation:
    """Fails by losing the server during its first `deaths` runs."""

    def __init__(self, connector: _Connector, *, deaths: int) -> None:
        self.clients: list[InMemoryClient] = []
        self._connector = connector
        self._deaths = deaths

    async def __call__(self, client: InMemoryClient) -> str:
        self.clients.append(client)
        if len(self.clients) <= self._deaths:
            self._connector.kill()
            msg = "All connection attempts failed"
            raise httpx2.ConnectError(msg)
        return "done"


async def test_events_connection_reruns_an_operation_that_lost_its_client(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    connector = _Connector(monkeypatch)
    operation = _DyingOperation(connector, deaths=1)
    async with open_events_connection(connector, attempts=1) as events:
        result = await events.call(operation)
    assert result == "done"
    assert operation.clients == connector.clients
    assert len(connector.clients) == 2
    assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]


async def test_events_connection_gives_up_when_the_new_client_dies_too(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    connector = _Connector(monkeypatch)
    operation = _DyingOperation(connector, deaths=2)
    async with open_events_connection(connector, attempts=1) as events:
        with pytest.raises(McpUnavailableError) as raised:
            _: str = await events.call(operation)
        assert len(operation.clients) == 2
        # Each dead client is reported once, also by the call that follows.
        assert await events.call(operation) == "done"
    assert isinstance(raised.value.__cause__, httpx2.ConnectError)
    assert connection_logs(capfire) == [
        (LOST, WARN, None),
        (REOPENED, INFO, 1),
        (LOST, WARN, None),
        (REOPENED, INFO, 1),
    ]


@pytest.mark.parametrize(
    "error",
    [ToolError("Unknown task_id: x"), RuntimeError("model unavailable")],
    ids=["tool error", "other error"],
)
async def test_events_connection_passes_on_errors_of_a_live_client(
    error: Exception, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    connector = _Connector(monkeypatch)
    runs: list[InMemoryClient] = []

    async def fail(client: InMemoryClient) -> None:
        runs.append(client)
        raise error

    async with open_events_connection(connector, attempts=1) as events:
        with pytest.raises(type(error)) as raised:
            await events.call(fail)
    assert raised.value is error
    assert len(runs) == 1
    assert connector.calls == 1
    assert connection_logs(capfire) == []


async def test_events_connection_passes_on_a_tool_error_without_rerunning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connector = _Connector(monkeypatch)
    runs: list[InMemoryClient] = []

    async def answer_then_die(client: InMemoryClient) -> None:
        runs.append(client)
        connector.kill()
        msg = "Unknown task_id: x"
        raise ToolError(msg)

    async with open_events_connection(connector, attempts=1) as events:
        with pytest.raises(ToolError):
            await events.call(answer_then_die)
    assert len(runs) == 1
    assert connector.calls == 1


@pytest.mark.parametrize(
    "error",
    [ToolError("Unknown task_id: x"), RuntimeError("model unavailable")],
    ids=["tool error", "other error"],
)
async def test_events_connection_passes_on_errors_of_a_rerun(
    error: Exception, monkeypatch: pytest.MonkeyPatch
) -> None:
    connector = _Connector(monkeypatch)

    async def die_then_fail(client: InMemoryClient) -> None:
        if client is connector.clients[0]:
            connector.kill()
            msg = "All connection attempts failed"
            raise httpx2.ConnectError(msg)
        raise error

    async with open_events_connection(connector, attempts=1) as events:
        with pytest.raises(type(error)) as raised:
            await events.call(die_then_fail)
    assert raised.value is error
    assert connector.calls == 2


async def test_events_connection_reports_a_client_lost_to_two_callers_once(
    monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    connector = _Connector(monkeypatch)
    async with open_events_connection(connector, attempts=1) as events:

        async def die_and_be_replaced(_client: InMemoryClient) -> None:
            connector.kill()
            if connector.calls == 2:
                # Another caller notices and reconnects before this one fails.
                await events.call(_ping)
            msg = "All connection attempts failed"
            raise httpx2.ConnectError(msg)

        with pytest.raises(McpUnavailableError):
            await events.call(die_and_be_replaced)
    assert connector.calls == 3
    assert [message for message, _, _ in connection_logs(capfire)] == [
        LOST,
        REOPENED,
        LOST,
        REOPENED,
    ]


@pytest.mark.parametrize("error", CONNECTION_FAILURES)
async def test_events_connection_retries_a_reconnect_that_fails_to_connect(
    error: Exception, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
) -> None:
    connector = _Connector(monkeypatch, failing={2, 3}, error=error)
    sleeps: list[float] = []

    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)

    async with open_events_connection(connector, attempts=5, sleep=sleep) as events:
        connector.kill()
        names = await events.call(_tool_names)
    assert names == TOOL_NAMES
    assert connector.calls == 1 + 3
    assert sleeps == [1.0, 1.0]
    assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 3)]


@pytest.mark.parametrize("error", CONNECTION_FAILURES)
async def test_events_connection_is_unavailable_after_every_attempt_fails_to_connect(
    error: Exception, monkeypatch: pytest.MonkeyPatch
) -> None:
    connector = _Connector(monkeypatch, failing=range(2, 100), error=error)
    sleeps: list[float] = []

    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)

    async with open_events_connection(connector, attempts=3, sleep=sleep) as events:
        connector.kill()
        with pytest.raises(McpUnavailableError):
            await events.call(_ping)
    assert connector.calls == 1 + 3
    assert sleeps == [1.0, 1.0]
