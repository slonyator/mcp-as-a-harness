import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, aclosing
from functools import partial
from typing import Final, final, override

import pytest
from fastmcp import Client
from fastmcp.client.transports import ClientTransport, StreamableHttpTransport
from fastmcp.exceptions import ToolError
from fastmcp_events import EventOccurrence, EventsClientExtension
from logfire.testing import CaptureLogfire

from mcp_harness.contract import (
    COMPLETE_TASK,
    CREATE_TASK,
    GET_TASK,
    TASK_COMPLETED,
    connection,
    get_task_arguments,
    task_completed_from,
)
from mcp_harness.contract.connection import Session, UnavailableError
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.support.client import (
    INFO,
    LOST,
    REOPENED,
    WARN,
    connection_logs,
    create_and_complete,
    wait_for_logs,
)
from tests.support.http_server import RestartableMcpServer

type HttpClient = Client[StreamableHttpTransport]

GIVE_UP: Final = "could not connect to the MCP server after 3 attempts"
POLL_SECONDS: Final = 0.01

pytestmark = [
    pytest.mark.filterwarnings("ignore:Found propagated context:RuntimeWarning"),
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]


def worker(mcp: RestartableMcpServer) -> AbstractAsyncContextManager[HttpClient]:
    return Session.http(mcp.url, EventsClientExtension())


def session_on(
    mcp: RestartableMcpServer,
    *,
    attempts: int = 1,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> Session[StreamableHttpTransport]:
    connect = partial(Session.http, mcp.url, EventsClientExtension())
    return Session(connect, attempts=attempts, sleep=sleep)


async def tool_names[TransportT: ClientTransport](
    client: Client[TransportT],
) -> set[str]:
    return {tool.name for tool in await client.list_tools()}


async def identity(client: HttpClient) -> HttpClient:
    return client


def disconnected() -> bool:
    return False


async def until_disconnected(client: HttpClient) -> None:
    for _ in range(int(EVENT_TIMEOUT / POLL_SECONDS)):
        if not client.is_connected():
            return
        await asyncio.sleep(POLL_SECONDS)
    msg = "the client never noticed its server stop"
    raise AssertionError(msg)


async def close(occurrences: AsyncGenerator[EventOccurrence]) -> None:
    async with aclosing(occurrences):
        pass


async def drain(occurrences: AsyncGenerator[EventOccurrence]) -> None:
    async with aclosing(occurrences):
        async for _occurrence in occurrences:
            pass


async def stop_under_open_feed(
    session: Session[StreamableHttpTransport], mcp: RestartableMcpServer
) -> None:
    """Stop the server while a feed is open, which is how a client notices it."""
    feed = await session.follow(TASK_COMPLETED, on_loss="end")
    draining = asyncio.create_task(drain(aiter(feed)))
    await asyncio.sleep(POLL_SECONDS)
    await mcp.stop()
    async with asyncio.timeout(EVENT_TIMEOUT):
        await draining


@final
class Sleeps:
    """A pause that records its length and starts the server at pause `starts_at`."""

    def __init__(self, mcp: RestartableMcpServer, starts_at: int) -> None:
        self.mcp = mcp
        self.starts_at = starts_at
        self.seconds: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.seconds.append(seconds)
        if len(self.seconds) == self.starts_at:
            await self.mcp.start()


async def next_id(occurrences: AsyncGenerator[EventOccurrence]) -> str:
    async with asyncio.timeout(EVENT_TIMEOUT):
        return task_completed_from(await anext(occurrences)).task_id


class TestHttp:
    @pytest.mark.asyncio
    async def test_connects_to_the_server_at_the_url_and_disconnects_on_exit(
        self,
    ) -> None:
        async with RestartableMcpServer() as mcp, Session.http(mcp.url) as client:
            connected = client.is_connected()
            names = await tool_names(client)
        assert connected
        assert names == {CREATE_TASK, GET_TASK, COMPLETE_TASK}
        assert not client.is_connected()


class TestCall:
    @pytest.mark.asyncio
    async def test_runs_the_operation_on_a_connected_client(self) -> None:
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            names = await session.call(tool_names)
        assert names == {CREATE_TASK, GET_TASK, COMPLETE_TASK}

    @pytest.mark.asyncio
    async def test_gives_up_the_first_connection_after_the_attempts(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            sleeps = Sleeps(mcp, starts_at=99)
            with pytest.raises(UnavailableError, match=GIVE_UP):
                async with session_on(mcp, attempts=3, sleep=sleeps):
                    pass
        assert sleeps.seconds == [1.0, 1.0]

    @pytest.mark.asyncio
    async def test_passes_a_tool_error_on_without_rerunning(
        self, capfire: CaptureLogfire
    ) -> None:
        async def unknown(client: HttpClient) -> str:
            _ = await client.call_tool(GET_TASK, get_task_arguments("nope"))
            return "found"

        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            with pytest.raises(ToolError, match="nope"):
                _: str = await session.call(unknown)
        assert connection_logs(capfire) == []

    @pytest.mark.asyncio
    async def test_replaces_a_lost_client_before_running(
        self, capfire: CaptureLogfire
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                first = await session.call(identity)
                await stop_under_open_feed(session, mcp)
                await mcp.start()
                second = await session.call(identity)
                names = await session.call(tool_names)
        assert second is not first
        assert names == {CREATE_TASK, GET_TASK, COMPLETE_TASK}
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_runs_an_operation_that_lost_its_client_once_more(
        self, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:

                async def dying(client: HttpClient) -> str:
                    runs.append(client)
                    if len(runs) == 1:
                        await stop_under_open_feed(session, mcp)
                        await mcp.start()
                        _ = await client.list_tools()
                    return "done"

                result = await session.call(dying)
        assert result == "done"
        assert runs[0] is not runs[1]
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_gives_up_when_the_new_client_is_lost_too(
        self, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:

                async def dying(client: HttpClient) -> str:
                    runs.append(client)
                    if len(runs) <= 2:
                        await stop_under_open_feed(session, mcp)
                        await mcp.start()
                        _ = await client.list_tools()
                    return "done"

                with pytest.raises(UnavailableError):
                    _: str = await session.call(dying)
                result = await session.call(dying)
        assert result == "done"
        assert connection_logs(capfire) == [
            (LOST, WARN, None),
            (REOPENED, INFO, 1),
            (LOST, WARN, None),
            (REOPENED, INFO, 1),
        ]

    @pytest.mark.asyncio
    async def test_gives_up_after_the_attempts_and_tries_again_on_the_next_call(
        self, capfire: CaptureLogfire
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                sleeps = Sleeps(mcp, starts_at=99)
                async with session_on(mcp, attempts=3, sleep=sleeps) as session:
                    await stop_under_open_feed(session, mcp)
                    with pytest.raises(UnavailableError, match=GIVE_UP):
                        _: HttpClient = await session.call(identity)
                    await mcp.start()
                    names = await session.call(tool_names)
        assert names == {CREATE_TASK, GET_TASK, COMPLETE_TASK}
        assert sleeps.seconds == [1.0, 1.0]
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_shares_one_reconnect_between_concurrent_calls(
        self, capfire: CaptureLogfire
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                await stop_under_open_feed(session, mcp)
                await mcp.start()
                first, second = await asyncio.gather(
                    session.call(identity), session.call(identity)
                )
        assert first is second
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("error", [ValueError("bad"), ToolError("bad")])
    async def test_passes_on_the_error_of_the_rerun(
        self, error: Exception, capfire: CaptureLogfire
    ) -> None:
        runs: list[HttpClient] = []
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:

                async def failing(client: HttpClient) -> str:
                    runs.append(client)
                    if len(runs) == 1:
                        await stop_under_open_feed(session, mcp)
                        await mcp.start()
                        _ = await client.list_tools()
                    raise error

                with pytest.raises(type(error), match="bad"):
                    _: str = await session.call(failing)
        assert len(runs) == 2
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_passes_on_the_error_of_a_client_that_stays_connected(
        self, capfire: CaptureLogfire
    ) -> None:
        async def failing(_client: HttpClient) -> str:
            msg = "bad operation"
            raise ValueError(msg)

        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            with pytest.raises(ValueError, match="bad operation"):
                _: str = await session.call(failing)
        assert connection_logs(capfire) == []


class TestAclose:
    @pytest.mark.asyncio
    async def test_closes_a_lost_client_without_raising(self) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                await stop_under_open_feed(session, mcp)
                await session.aclose()

    @pytest.mark.asyncio
    async def test_stops_a_reconnect_in_progress(self) -> None:
        entered = asyncio.Event()
        release = asyncio.Event()

        async def sleep(_seconds: float) -> None:
            entered.set()
            _ = await release.wait()

        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                session = session_on(mcp, attempts=3, sleep=sleep)
                async with session:
                    await stop_under_open_feed(session, mcp)
                    waiting = asyncio.create_task(session.call(identity))
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        _ = await entered.wait()
                    await session.aclose()
                    with pytest.raises(UnavailableError):
                        await waiting


class Scripted:
    """A stream that ends at once, as one does when its server closes it."""

    def __init__(
        self, _client: HttpClient, _event_type: str, *, cursor: str | None
    ) -> None:
        self.cursor: str | None = cursor

    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        for occurrence in tuple[EventOccurrence, ...]():
            yield occurrence


class Failing(Scripted):
    """A stream that fails at once."""

    @override
    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        for occurrence in tuple[EventOccurrence, ...]():
            yield occurrence
        msg = "stream dropped"
        raise RuntimeError(msg)


class TestFollow:
    @pytest.mark.asyncio
    async def test_delivers_only_events_after_the_call(self) -> None:
        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp) as session,
                worker(mcp) as other,
            ):
                _ = await create_and_complete(other, "Before.")
                occurrences = aiter(await session.follow(TASK_COMPLETED))
                after = await create_and_complete(other, "After.")
                received = await next_id(occurrences)
                await close(occurrences)
        assert received == after.task_id

    @pytest.mark.asyncio
    async def test_resumes_after_a_lost_server(self, capfire: CaptureLogfire) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                sleeps = Sleeps(mcp, starts_at=1)
                async with session_on(mcp, attempts=2, sleep=sleeps) as session:
                    occurrences = aiter(await session.follow(TASK_COMPLETED))
                    waiting = asyncio.create_task(next_id(occurrences))
                    await asyncio.sleep(POLL_SECONDS)
                    await mcp.stop()
                    await wait_for_logs(capfire, REOPENED, 1)
                    async with worker(mcp) as other:
                        after = await create_and_complete(other, "After.")
                    received = await waiting
                    await close(occurrences)
        assert received == after.task_id
        assert sleeps.seconds == [1.0]
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 2)]

    @pytest.mark.asyncio
    async def test_retries_every_interval_while_the_server_stays_away(
        self, capfire: CaptureLogfire
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                sleeps = Sleeps(mcp, starts_at=3)
                async with session_on(mcp, sleep=sleeps) as session:
                    feed = await session.follow(TASK_COMPLETED, on_loss="retry")
                    occurrences = aiter(feed)
                    waiting = asyncio.create_task(next_id(occurrences))
                    await asyncio.sleep(POLL_SECONDS)
                    await mcp.stop()
                    await wait_for_logs(capfire, REOPENED, 1)
                    async with worker(mcp) as other:
                        after = await create_and_complete(other, "After.")
                    received = await waiting
                    await close(occurrences)
        assert received == after.task_id
        assert sleeps.seconds == [1.0, 1.0, 1.0]

    @pytest.mark.asyncio
    async def test_raises_when_unreachable_and_continues_from_the_cursor(
        self,
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                feed = await session.follow(TASK_COMPLETED)
                waiting = asyncio.create_task(next_id(aiter(feed)))
                await asyncio.sleep(POLL_SECONDS)
                await mcp.stop()
                with pytest.raises(UnavailableError):
                    _ = await waiting
                await mcp.start()
                async with worker(mcp) as other:
                    again = aiter(feed)
                    waiting = asyncio.create_task(next_id(again))
                    await asyncio.sleep(POLL_SECONDS)
                    after = await create_and_complete(other, "After.")
                    received = await waiting
                await close(again)
        assert received == after.task_id

    @pytest.mark.asyncio
    async def test_ends_when_the_server_is_lost_and_the_loss_is_to_end(self) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                feed = await session.follow(TASK_COMPLETED, on_loss="end")
                draining = asyncio.create_task(drain(aiter(feed)))
                await asyncio.sleep(POLL_SECONDS)
                await mcp.stop()
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await draining

    @pytest.mark.asyncio
    async def test_continues_from_a_given_cursor(self) -> None:
        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp) as session,
                worker(mcp) as other,
            ):
                start = (await session.follow(TASK_COMPLETED)).cursor
                missed = await create_and_complete(other, "Missed.")
                feed = await session.follow(TASK_COMPLETED, cursor=start)
                occurrences = aiter(feed)
                received = await next_id(occurrences)
                await close(occurrences)
        assert received == missed.task_id

    @pytest.mark.asyncio
    async def test_ends_when_its_stream_ends_while_the_client_is_connected(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(connection, "subscribe", Scripted)
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            feed = await session.follow(TASK_COMPLETED)
            await drain(aiter(feed))

    @pytest.mark.asyncio
    async def test_raises_the_failure_of_its_stream_while_the_client_is_connected(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(connection, "subscribe", Failing)
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            feed = await session.follow(TASK_COMPLETED)
            with pytest.raises(RuntimeError, match="stream dropped"):
                await drain(aiter(feed))

    @pytest.mark.asyncio
    async def test_ends_when_its_stream_fails_with_a_lost_client(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:

        def failing_after_loss(
            client: HttpClient, event_type: str, *, cursor: str | None
        ) -> Failing:
            monkeypatch.setattr(client, "is_connected", disconnected)
            return Failing(client, event_type, cursor=cursor)

        monkeypatch.setattr(connection, "subscribe", failing_after_loss)
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            feed = await session.follow(TASK_COMPLETED, on_loss="end")
            await drain(aiter(feed))
        assert connection_logs(capfire) == [(LOST, WARN, None)]


class TestCursor:
    @pytest.mark.asyncio
    async def test_moves_with_the_delivered_occurrences(self) -> None:
        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp) as session,
                worker(mcp) as other,
            ):
                feed = await session.follow(TASK_COMPLETED)
                start = feed.cursor
                occurrences = aiter(feed)
                done = await create_and_complete(other, "One.")
                received = await next_id(occurrences)
                await close(occurrences)
        assert received == done.task_id
        assert start is not None
        assert feed.cursor not in {None, start}
