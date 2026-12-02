import asyncio
from collections.abc import AsyncGenerator, Callable, Collection
from contextlib import AbstractAsyncContextManager, aclosing, asynccontextmanager
from typing import Final, final

import httpx2
import pytest
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import ToolError
from fastmcp_events import EventOccurrence, EventSubscription, models
from logfire.testing import CaptureLogfire

from mcp_harness.client_agent.connection import (
    PROTOCOL_ERROR,
    ConnectionFailedError,
    EventsConnection,
    McpUnavailableError,
    ServerLostError,
    open_client,
    open_events_connection,
)
from mcp_harness.contract import (
    COMPLETE_TASK,
    CREATE_TASK,
    GET_TASK,
    TASK_COMPLETED,
    subscribe,
    task_completed_from,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    connect,
    tolerate_unclosed_push_stream,
)
from tests.support.client_agent import (
    INFO,
    LOST,
    REOPENED,
    WARN,
    connection_logs,
    create_and_complete,
)
from tests.support.http_server import RestartableMcpServer

TOOL_NAMES: Final = {CREATE_TASK, GET_TASK, COMPLETE_TASK}


def flaky(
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


def disconnected() -> bool:
    return False


@final
class Connector:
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
        self.server = create_server()

    @asynccontextmanager
    async def __call__(self) -> AsyncGenerator[InMemoryClient]:
        self.calls += 1
        if self.calls in self._failing:
            raise self._error
        async with connect(self.server) as client:
            self.clients.append(client)
            yield client
            if client in self._dead:
                raise self._exit_error

    def kill(self) -> None:
        """Make the latest client dead."""
        client = self.clients[-1]
        self._dead.append(client)
        self._monkeypatch.setattr(client, "is_connected", disconnected)


async def tool_names[TransportT: ClientTransport](
    client: Client[TransportT],
) -> set[str]:
    return {tool.name for tool in await client.list_tools()}


async def ping(client: InMemoryClient) -> None:
    _ = await client.list_tools()


def status_error() -> httpx2.HTTPStatusError:
    request = httpx2.Request("POST", "http://mcp-server:8000/mcp")
    response = httpx2.Response(503, request=request)
    return httpx2.HTTPStatusError("503", request=request, response=response)


CONNECTION_FAILURES: Final = (
    pytest.param(PROTOCOL_ERROR(-32603, "Server returned an error"), id="protocol"),
    pytest.param(status_error(), id="http status"),
    pytest.param(httpx2.ReadError("connection reset"), id="transport"),
    pytest.param(
        ExceptionGroup("connect failed", [httpx2.ReadError("connection reset")]),
        id="group",
    ),
)


async def same_client(client: InMemoryClient) -> InMemoryClient:
    return client


@final
class HeldSleep:
    """A retry delay that lasts until the test releases it."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def __call__(self, _seconds: float) -> None:
        self.entered.set()
        _ = await self.release.wait()


@final
class DyingOperation:
    """Fails by losing the server during its first `deaths` runs."""

    def __init__(self, connector: Connector, *, deaths: int) -> None:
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


class TestOpen:
    @pytest.mark.asyncio
    async def test_gives_up_after_the_configured_attempts(self) -> None:
        attempts: list[int] = []
        sleeps: list[float] = []

        async def sleep(seconds: float) -> None:
            sleeps.append(seconds)

        connection = EventsConnection(flaky(99, attempts), attempts=3, sleep=sleep)

        with pytest.raises(ConnectionFailedError, match="after 3 attempts"):
            await connection.open()
        assert attempts == [1, 2, 3]
        assert sleeps == [1.0, 1.0]

    @pytest.mark.asyncio
    async def test_proceeds_once_a_connection_succeeds(self) -> None:
        attempts: list[int] = []
        sleeps: list[float] = []

        async def sleep(seconds: float) -> None:
            sleeps.append(seconds)

        connection = EventsConnection(flaky(2, attempts), attempts=20, sleep=sleep)
        await connection.open()
        try:
            tools = await connection.call(tool_names)
        finally:
            await connection.aclose()
        assert tools == TOOL_NAMES
        assert attempts == [1, 2, 3]
        assert sleeps == [1.0, 1.0]

    @pytest.mark.asyncio
    async def test_does_not_retry_an_error_that_is_not_a_failed_connection(
        self,
    ) -> None:
        calls: list[int] = []

        @asynccontextmanager
        async def broken() -> AsyncGenerator[InMemoryClient]:
            calls.append(1)
            msg = "unexpected"
            if calls:
                raise ValueError(msg)
            async with connect(create_server()) as client:
                yield client

        connection = EventsConnection(broken, attempts=3)

        with pytest.raises(ValueError, match="unexpected"):
            await connection.open()
        assert calls == [1]


class TestOpenEventsConnection:
    @pytest.mark.asyncio
    async def test_yields_a_connected_connection_and_closes_it_on_exit(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connector = Connector(monkeypatch)
        async with open_events_connection(connector, attempts=1) as events:
            names = await events.call(tool_names)
        assert names == TOOL_NAMES
        assert not connector.clients[0].is_connected()

    @pytest.mark.asyncio
    async def test_closes_the_connection_when_the_body_raises(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connector = Connector(monkeypatch)

        async def fail_inside() -> None:
            async with open_events_connection(connector, attempts=1):
                msg = "body failed"
                raise ValueError(msg)

        with pytest.raises(ValueError, match="body failed"):
            await fail_inside()
        assert not connector.clients[0].is_connected()

    @pytest.mark.asyncio
    async def test_gives_up_when_no_attempt_connects(self) -> None:
        attempts: list[int] = []

        async def sleep(_seconds: float) -> None:
            await asyncio.sleep(0)

        with pytest.raises(ConnectionFailedError, match="after 2 attempts"):
            async with open_events_connection(
                flaky(99, attempts), attempts=2, sleep=sleep
            ):
                pytest.fail("connected unexpectedly")
        assert attempts == [1, 2]


class TestOpenClient:
    @pytest.mark.asyncio
    @pytest.mark.filterwarnings("ignore:Found propagated context:RuntimeWarning")
    async def test_connects_to_the_server_at_the_url_and_disconnects_on_exit(
        self,
    ) -> None:
        async with RestartableMcpServer() as mcp, open_client(mcp.url) as client:
            connected = client.is_connected()
            names = await tool_names(client)
        assert connected
        assert names == TOOL_NAMES
        assert not client.is_connected()


class TestAclose:
    @pytest.mark.parametrize("error", CONNECTION_FAILURES)
    @pytest.mark.asyncio
    async def test_events_connection_closes_a_dead_client_without_raising(
        self, error: Exception, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connector = Connector(monkeypatch, exit_error=error)
        async with open_events_connection(connector, attempts=1) as events:
            connector.kill()
            await events.aclose()
        assert connector.calls == 1

    @pytest.mark.asyncio
    async def test_events_connection_close_stops_a_reconnect_in_progress(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connector = Connector(monkeypatch, failing={2})
        sleep = HeldSleep()
        async with open_events_connection(connector, attempts=3, sleep=sleep) as events:
            connector.kill()
            waiting = asyncio.create_task(events.call(ping))
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await sleep.entered.wait()
                await events.aclose()
                sleep.release.set()
                with pytest.raises(McpUnavailableError):
                    await waiting
        assert connector.calls == 2


class TestCall:
    @pytest.mark.asyncio
    async def test_events_connection_reconnects_a_dead_client(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        connector = Connector(monkeypatch, failing={2, 3})
        sleeps: list[float] = []

        async def sleep(seconds: float) -> None:
            sleeps.append(seconds)

        async with open_events_connection(connector, attempts=5, sleep=sleep) as events:
            connector.kill()
            names = await events.call(tool_names)
        assert names == TOOL_NAMES
        assert connector.calls == 1 + 3
        assert sleeps == [1.0, 1.0]
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 3)]

    @pytest.mark.asyncio
    async def test_events_connection_gives_up_and_tries_again_on_the_next_call(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        connector = Connector(monkeypatch, failing=range(2, 100))
        sleeps: list[float] = []

        async def sleep(seconds: float) -> None:
            sleeps.append(seconds)

        async with open_events_connection(connector, attempts=3, sleep=sleep) as events:
            connector.kill()
            with pytest.raises(McpUnavailableError):
                await events.call(ping)
            assert connector.calls == 1 + 3
            assert sleeps == [1.0, 1.0]
            with pytest.raises(McpUnavailableError):
                await events.call(ping)
            assert connector.calls == 1 + 3 + 3
        assert connection_logs(capfire) == [(LOST, WARN, None)]

    @pytest.mark.asyncio
    async def test_events_connection_shares_one_reconnect_between_concurrent_calls(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        connector = Connector(monkeypatch)
        async with open_events_connection(connector, attempts=3) as events:
            connector.kill()
            first, second = await asyncio.gather(
                events.call(same_client), events.call(same_client)
            )
        assert connector.calls == 1 + 1
        assert first is second is connector.clients[-1]
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_events_connection_gives_concurrent_calls_the_same_failure(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        connector = Connector(monkeypatch, failing=range(2, 100))

        async def sleep(_seconds: float) -> None:
            await asyncio.sleep(0)

        async with open_events_connection(connector, attempts=3, sleep=sleep) as events:
            connector.kill()
            first, second = await asyncio.gather(
                events.call(ping), events.call(ping), return_exceptions=True
            )
        assert connector.calls == 1 + 3
        assert isinstance(first, McpUnavailableError)
        assert first is second
        assert connection_logs(capfire) == [(LOST, WARN, None)]

    @pytest.mark.asyncio
    async def test_events_connection_keeps_reconnecting_when_one_caller_is_cancelled(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connector = Connector(monkeypatch, failing={2})
        sleep = HeldSleep()
        async with open_events_connection(connector, attempts=3, sleep=sleep) as events:
            connector.kill()
            leaving = asyncio.create_task(events.call(same_client))
            staying = asyncio.create_task(events.call(same_client))
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await sleep.entered.wait()
                _ = leaving.cancel()
                _done, _pending = await asyncio.wait([leaving])
                sleep.release.set()
                client = await staying
        assert leaving.cancelled()
        assert client is connector.clients[-1]
        assert connector.calls == 1 + 2

    @pytest.mark.asyncio
    async def test_events_connection_reruns_an_operation_that_lost_its_client(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        connector = Connector(monkeypatch)
        operation = DyingOperation(connector, deaths=1)
        async with open_events_connection(connector, attempts=1) as events:
            result = await events.call(operation)
        assert result == "done"
        assert operation.clients == connector.clients
        assert len(connector.clients) == 2
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_events_connection_gives_up_when_the_new_client_dies_too(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        connector = Connector(monkeypatch)
        operation = DyingOperation(connector, deaths=2)
        async with open_events_connection(connector, attempts=1) as events:
            with pytest.raises(McpUnavailableError) as raised:
                _: str = await events.call(operation)
            assert len(operation.clients) == 2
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
    @pytest.mark.asyncio
    async def test_events_connection_passes_on_errors_of_a_live_client(
        self, error: Exception, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        connector = Connector(monkeypatch)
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

    @pytest.mark.asyncio
    async def test_events_connection_passes_on_a_tool_error_without_rerunning(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connector = Connector(monkeypatch)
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
    @pytest.mark.asyncio
    async def test_events_connection_passes_on_errors_of_a_rerun(
        self, error: Exception, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connector = Connector(monkeypatch)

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

    @pytest.mark.asyncio
    async def test_events_connection_reports_a_client_lost_to_two_callers_once(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        connector = Connector(monkeypatch)
        async with open_events_connection(connector, attempts=1) as events:

            async def die_and_be_replaced(_client: InMemoryClient) -> None:
                connector.kill()
                if connector.calls == 2:
                    await events.call(ping)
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
    @pytest.mark.asyncio
    async def test_events_connection_retries_a_reconnect_that_fails_to_connect(
        self, error: Exception, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        connector = Connector(monkeypatch, failing={2, 3}, error=error)
        sleeps: list[float] = []

        async def sleep(seconds: float) -> None:
            sleeps.append(seconds)

        async with open_events_connection(connector, attempts=5, sleep=sleep) as events:
            connector.kill()
            names = await events.call(tool_names)
        assert names == TOOL_NAMES
        assert connector.calls == 1 + 3
        assert sleeps == [1.0, 1.0]
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 3)]


@final
class EndingStream:
    """A stream without occurrences that ends as scripted."""

    def __init__(
        self,
        cursor: str | None,
        *,
        on_end: Callable[[], None] = lambda: None,
        error: Exception | None = None,
    ) -> None:
        self.cursor = cursor
        self._on_end = on_end
        self._error = error
        self._occurrences: list[EventOccurrence] = []

    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        self._on_end()
        if self._error is not None:
            raise self._error
        for occurrence in self._occurrences:
            yield occurrence


@final
class DyingStream:
    """A real subscription that loses its server after its first occurrence."""

    def __init__(self, connector: Connector, subscription: EventSubscription) -> None:
        self._connector = connector
        self._subscription = subscription

    @property
    def cursor(self) -> str | None:
        return self._subscription.cursor

    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        async for occurrence in aiter(self._subscription):
            yield occurrence
            self._connector.kill()
            msg = "All connection attempts failed"
            raise httpx2.ConnectError(msg)


async def completed_ids(
    occurrences: AsyncGenerator[EventOccurrence],
) -> AsyncGenerator[str]:
    async with aclosing(occurrences):
        async for occurrence in occurrences:
            yield task_completed_from(occurrence).task_id


async def first(task_ids: AsyncGenerator[str]) -> str:
    async with aclosing(task_ids):
        async for task_id in task_ids:
            return task_id
    pytest.fail("the subscription ended")


async def through(task_ids: AsyncGenerator[str], task_id: str) -> list[str]:
    received: list[str] = []
    async with aclosing(task_ids):
        async for received_id in task_ids:
            received.append(received_id)
            if received_id == task_id:
                return received
    pytest.fail("the subscription ended")


async def open_completed(client: InMemoryClient) -> EventSubscription:
    return subscribe(client, TASK_COMPLETED)


async def open_from_now(client: InMemoryClient) -> EventSubscription:
    request = models.PollEventsRequest(
        params=models.PollEventsParams(name=TASK_COMPLETED)
    )
    position = await client.session.send_request(request, models.PollEventsResult)
    return subscribe(client, TASK_COMPLETED, cursor=position.cursor)


class TestSubscribe:
    @pytest.mark.asyncio
    async def test_yields_the_occurrences_of_the_subscription(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connector = Connector(monkeypatch)
        async with (
            open_events_connection(connector, attempts=1) as events,
            connect(connector.server) as worker,
        ):
            occurrences = completed_ids(await events.subscribe(open_from_now))
            created = await create_and_complete(worker, "Text.")
            with tolerate_unclosed_push_stream():
                async with asyncio.timeout(EVENT_TIMEOUT):
                    received = await first(occurrences)
        assert received == created.task_id

    @pytest.mark.asyncio
    async def test_raises_a_failure_of_its_stream_while_the_client_is_connected(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connector = Connector(monkeypatch)
        failure = ValueError("malformed")

        async def open_failing(_client: InMemoryClient) -> EndingStream:
            return EndingStream("c1", error=failure)

        async with open_events_connection(connector, attempts=1) as events:
            occurrences = completed_ids(await events.subscribe(open_failing))
            with pytest.raises(ValueError, match="malformed") as raised:
                _ = await anext(occurrences)
        assert raised.value is failure

    @pytest.mark.asyncio
    async def test_ends_when_its_stream_ends_with_a_connected_client(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        connector = Connector(monkeypatch)

        async def open_ending(_client: InMemoryClient) -> EndingStream:
            return EndingStream("c1")

        async with open_events_connection(connector, attempts=1) as events:
            occurrences = completed_ids(await events.subscribe(open_ending))
            remaining = [task_id async for task_id in occurrences]
        assert remaining == []
        assert connection_logs(capfire) == []

    @pytest.mark.asyncio
    async def test_raises_server_lost_when_its_stream_fails_with_a_lost_client(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connector = Connector(monkeypatch)
        failure = httpx2.ConnectError("All connection attempts failed")

        async def open_failing(_client: InMemoryClient) -> EndingStream:
            return EndingStream("c1", on_end=connector.kill, error=failure)

        async with open_events_connection(connector, attempts=1) as events:
            occurrences = completed_ids(await events.subscribe(open_failing))
            with pytest.raises(ServerLostError) as raised:
                _ = await anext(occurrences)
        assert raised.value.cursor == "c1"
        assert raised.value.__cause__ is failure

    @pytest.mark.asyncio
    async def test_raises_server_lost_when_its_stream_ends_with_a_lost_client(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connector = Connector(monkeypatch)

        async def open_ending(_client: InMemoryClient) -> EndingStream:
            return EndingStream("c1", on_end=connector.kill)

        async with open_events_connection(connector, attempts=1) as events:
            occurrences = completed_ids(await events.subscribe(open_ending))
            with pytest.raises(ServerLostError) as raised:
                _ = await first(occurrences)
        assert raised.value.cursor == "c1"
        assert raised.value.__cause__ is None

    @pytest.mark.asyncio
    async def test_raises_server_lost_when_the_server_goes_away(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connector = Connector(monkeypatch)
        async with open_events_connection(connector, attempts=1) as events:
            occurrences = completed_ids(await events.subscribe(open_completed))
            with tolerate_unclosed_push_stream():
                waiting = asyncio.create_task(anext(occurrences))
                await asyncio.sleep(0)
                await events.aclose()
                async with asyncio.timeout(EVENT_TIMEOUT):
                    with pytest.raises(ServerLostError):
                        _ = await waiting

    @pytest.mark.asyncio
    async def test_opens_on_a_replaced_client(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        connector = Connector(monkeypatch, failing={2})
        sleeps: list[float] = []

        async def sleep(seconds: float) -> None:
            sleeps.append(seconds)

        opened: list[InMemoryClient] = []

        async def open_recorded(client: InMemoryClient) -> EventSubscription:
            opened.append(client)
            return subscribe(client, TASK_COMPLETED)

        async with open_events_connection(connector, attempts=3, sleep=sleep) as events:
            connector.kill()
            subscribed = completed_ids(await events.subscribe(open_recorded))
            async with aclosing(subscribed):
                pass
        assert opened == [connector.clients[-1]]
        assert len(connector.clients) == 2
        assert sleeps == [1.0]
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 2)]

    @pytest.mark.asyncio
    async def test_gives_up_after_one_bounded_round(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connector = Connector(monkeypatch, failing=range(2, 100))
        sleeps: list[float] = []

        async def sleep(seconds: float) -> None:
            sleeps.append(seconds)

        async with open_events_connection(connector, attempts=3, sleep=sleep) as events:
            connector.kill()
            with pytest.raises(McpUnavailableError):
                _ = completed_ids(await events.subscribe(open_completed))
        assert connector.calls == 1 + 3
        assert sleeps == [1.0, 1.0]

    @pytest.mark.asyncio
    async def test_a_new_subscription_at_the_signalled_cursor_continues(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        connector = Connector(monkeypatch)

        async def open_dying(client: InMemoryClient) -> DyingStream:
            return DyingStream(connector, await open_from_now(client))

        async with (
            open_events_connection(connector, attempts=1) as events,
            connect(connector.server) as worker,
        ):
            occurrences = completed_ids(await events.subscribe(open_dying))
            _ = await create_and_complete(worker, "First.")
            with tolerate_unclosed_push_stream():
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await anext(occurrences)
                    with pytest.raises(ServerLostError) as raised:
                        _ = await anext(occurrences)
                second = await create_and_complete(worker, "Second.")

                async def open_at_cursor(client: InMemoryClient) -> EventSubscription:
                    return subscribe(client, TASK_COMPLETED, cursor=raised.value.cursor)

                resumed = completed_ids(await events.subscribe(open_at_cursor))
                async with asyncio.timeout(EVENT_TIMEOUT):
                    received = await through(resumed, second.task_id)
        assert received[-1] == second.task_id
