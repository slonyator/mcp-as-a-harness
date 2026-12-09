import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import (
    AbstractAsyncContextManager,
    aclosing,
    asynccontextmanager,
    suppress,
)
from functools import partial
from typing import Final, final

import pytest
from fastmcp import Client
from fastmcp.client.transports import ClientTransport, StreamableHttpTransport
from fastmcp.exceptions import ToolError
from fastmcp_events import (
    EventOccurrence,
    EventsClientExtension,
    EventSubscription,
    models,
)
from logfire.testing import CaptureLogfire
from mcp.client.extension import ClientExtension
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.util.types import AttributeValue

from mcp_harness.contract import (
    COMPLETE_TASK,
    TASK_CREATED,
    complete_task_arguments,
    connection,
    subscribe,
    task_created_from,
)
from mcp_harness.contract.connection import (
    PROTOCOL_ERROR,
    Loss,
    Session,
    UnavailableError,
)
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.spans import logs
from tests.support.client import (
    INFO,
    LOST,
    REOPENED,
    RESULT,
    WARN,
    connection_logs,
    created_task_id,
    wait_for_logs,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.streams import Ending, Failing, Gated, Rejecting
from tests.support.unreachable import STALL, silent_app, stalling_app

type HttpClient = Client[StreamableHttpTransport]

STALL_TIMEOUT: Final = 0.2
GIVE_UP: Final = "could not connect to the MCP server after 3 attempts"
POLL_SECONDS: Final = 0.01
SETTLE: Final = 0.1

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
    timeout: float | None = None,
) -> Session[StreamableHttpTransport]:
    connect = (
        partial(Session.http, mcp.url, EventsClientExtension())
        if timeout is None
        else partial(Session.http, mcp.url, EventsClientExtension(), timeout=timeout)
    )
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
    feed = await session.follow(TASK_CREATED, on_loss="end")
    draining = asyncio.create_task(drain(aiter(feed)))
    await asyncio.sleep(POLL_SECONDS)
    await mcp.stop()
    async with asyncio.timeout(EVENT_TIMEOUT):
        await draining


def attempt_of(
    log: ReadableSpan,
) -> tuple[AttributeValue | None, AttributeValue | None]:
    assert log.attributes is not None
    return (log.attributes.get("attempt"), log.attributes.get("logfire.level_num"))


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
        return task_created_from(await anext(occurrences)).task_id


@final
class HeldPosition:
    """Connections whose first client keeps its first answer until `release`.

    The first request of that client is `follow`'s poll for the position.
    """

    def __init__(
        self, mcp: RestartableMcpServer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self.mcp = mcp
        self.monkeypatch = monkeypatch
        self.clients: list[HttpClient] = []
        self.answered = asyncio.Event()
        self.release = asyncio.Event()

    @asynccontextmanager
    async def connect(self) -> AsyncGenerator[HttpClient]:
        async with worker(self.mcp) as client:
            if not self.clients:
                self.hold_next_answer(client)
            self.clients.append(client)
            yield client

    def hold_next_answer(self, client: HttpClient) -> None:
        async def held(
            request: models.PollEventsRequest,
            result_type: type[models.PollEventsResult],
        ) -> models.PollEventsResult:
            self.monkeypatch.delattr(client.session, "send_request")
            answer = await client.session.send_request(request, result_type)
            self.answered.set()
            _ = await self.release.wait()
            return answer

        self.monkeypatch.setattr(client.session, "send_request", held)


def record_subscribers(monkeypatch: pytest.MonkeyPatch) -> list[HttpClient]:
    """The clients `follow` feeds subscribe on from now, in order."""
    subscribed: list[HttpClient] = []

    def record(
        client: HttpClient, event_type: str, *, cursor: str | None
    ) -> EventSubscription:
        subscribed.append(client)
        return subscribe(client, event_type, cursor=cursor)

    monkeypatch.setattr(connection, "subscribe", record)
    return subscribed


class TestHttp:
    @pytest.mark.asyncio
    async def test_connects_to_the_server_at_the_url_and_disconnects_on_exit(
        self,
    ) -> None:
        async with RestartableMcpServer() as mcp, Session.http(mcp.url) as client:
            connected = client.is_connected()
            names = await tool_names(client)
        assert connected
        assert COMPLETE_TASK in names
        assert not client.is_connected()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("given", "expected"),
        [(STALL_TIMEOUT, (STALL_TIMEOUT, STALL_TIMEOUT)), (None, (None, None))],
    )
    async def test_gives_every_client_the_timeout_for_requests_and_handshake(
        self,
        given: float | None,
        expected: tuple[float | None, float | None],
        monkeypatch: pytest.MonkeyPatch,
        capfire: CaptureLogfire,
    ) -> None:
        built: list[tuple[float | None, float | None]] = []

        class Recording(Client[StreamableHttpTransport]):
            def __init__(
                self,
                transport: StreamableHttpTransport,
                *,
                extensions: tuple[ClientExtension, ...] = (),
                timeout: float | None = None,
                init_timeout: float | None = None,
            ) -> None:
                built.append((timeout, init_timeout))
                super().__init__(
                    transport,
                    extensions=extensions,
                    timeout=timeout,
                    init_timeout=init_timeout,
                )

        monkeypatch.setattr(connection, "Client", Recording)
        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp, timeout=given) as session,
            ):
                await stop_under_open_feed(session, mcp)
                await mcp.start()
                _: HttpClient = await session.call(identity)
        assert built == [expected, expected]
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]

    @pytest.mark.asyncio
    async def test_ends_an_unanswered_request_with_a_request_timeout(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(stalling_app())
            async with Session.http(mcp.url, timeout=STALL_TIMEOUT) as client:
                async with asyncio.timeout(EVENT_TIMEOUT):
                    with pytest.raises(PROTOCOL_ERROR) as raised:
                        _ = await client.call_tool(STALL)
                still_connected = client.is_connected()
        assert str(raised.value) == "Request 'tools/call' timed out"
        assert still_connected


class TestCall:
    @pytest.mark.asyncio
    async def test_runs_the_operation_on_a_connected_client(self) -> None:
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            names = await session.call(tool_names)
        assert COMPLETE_TASK in names

    @pytest.mark.asyncio
    async def test_gives_up_the_first_connection_after_the_attempts(
        self, capfire: CaptureLogfire
    ) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            sleeps = Sleeps(mcp, starts_at=99)
            with pytest.raises(UnavailableError, match=GIVE_UP):
                async with session_on(mcp, attempts=3, sleep=sleeps):
                    pass
        failed = logs(capfire, "connection attempt {attempt} of {attempts} failed")
        assert sleeps.seconds == [1.0, 1.0]
        assert [attempt_of(log) for log in failed] == [(1, WARN), (2, WARN), (3, WARN)]

    @pytest.mark.asyncio
    async def test_passes_a_tool_error_on_without_rerunning(
        self, capfire: CaptureLogfire
    ) -> None:
        async def unknown(client: HttpClient) -> str:
            _ = await client.call_tool(
                COMPLETE_TASK, complete_task_arguments("nope", RESULT)
            )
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
        assert COMPLETE_TASK in names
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
        assert COMPLETE_TASK in names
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

    @pytest.mark.asyncio
    async def test_counts_an_unanswered_handshake_as_a_failed_attempt(
        self, capfire: CaptureLogfire
    ) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(silent_app())
            sleeps = Sleeps(mcp, starts_at=99)
            async with asyncio.timeout(EVENT_TIMEOUT):
                with pytest.raises(UnavailableError, match=GIVE_UP):
                    async with session_on(
                        mcp, attempts=3, sleep=sleeps, timeout=STALL_TIMEOUT
                    ):
                        pass
        failed = logs(capfire, "connection attempt {attempt} of {attempts} failed")
        assert sleeps.seconds == [1.0, 1.0]
        assert [attempt_of(log) for log in failed] == [(1, WARN), (2, WARN), (3, WARN)]

    @pytest.mark.asyncio
    async def test_gives_up_a_reconnect_whose_handshakes_go_unanswered(
        self, capfire: CaptureLogfire
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                sleeps = Sleeps(mcp, starts_at=99)
                async with session_on(
                    mcp, attempts=2, sleep=sleeps, timeout=STALL_TIMEOUT
                ) as session:
                    await stop_under_open_feed(session, mcp)
                    await mcp.start(silent_app())
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        with pytest.raises(UnavailableError, match="after 2 attempts"):
                            _: HttpClient = await session.call(identity)
        failed = logs(capfire, "connection attempt {attempt} of {attempts} failed")
        assert [attempt_of(log) for log in failed] == [(1, WARN), (2, WARN)]
        assert connection_logs(capfire) == [(LOST, WARN, None)]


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


class TestFollow:
    @pytest.mark.asyncio
    async def test_delivers_only_events_after_the_call(self) -> None:
        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp) as session,
                worker(mcp) as other,
            ):
                _ = await created_task_id(other, "Before.")
                occurrences = aiter(await session.follow(TASK_CREATED))
                after = await created_task_id(other, "After.")
                received = await next_id(occurrences)
                await close(occurrences)
        assert received == after

    @pytest.mark.asyncio
    async def test_resumes_after_a_lost_server(self, capfire: CaptureLogfire) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                sleeps = Sleeps(mcp, starts_at=1)
                async with session_on(mcp, attempts=2, sleep=sleeps) as session:
                    occurrences = aiter(await session.follow(TASK_CREATED))
                    waiting = asyncio.create_task(next_id(occurrences))
                    await asyncio.sleep(POLL_SECONDS)
                    await mcp.stop()
                    await wait_for_logs(capfire, REOPENED, 1)
                    async with worker(mcp) as other:
                        after = await created_task_id(other, "After.")
                    received = await waiting
                    await close(occurrences)
        assert received == after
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
                    feed = await session.follow(TASK_CREATED, on_loss="retry")
                    occurrences = aiter(feed)
                    waiting = asyncio.create_task(next_id(occurrences))
                    await asyncio.sleep(POLL_SECONDS)
                    await mcp.stop()
                    await wait_for_logs(capfire, REOPENED, 1)
                    async with worker(mcp) as other:
                        after = await created_task_id(other, "After.")
                    received = await waiting
                    await close(occurrences)
        assert received == after
        assert sleeps.seconds == [1.0, 1.0, 1.0]

    @pytest.mark.asyncio
    async def test_raises_when_unreachable_and_continues_from_the_cursor(
        self,
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                feed = await session.follow(TASK_CREATED)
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
                    after = await created_task_id(other, "After.")
                    received = await waiting
                await close(again)
        assert received == after

    @pytest.mark.asyncio
    async def test_ends_when_the_server_is_lost_and_the_loss_is_to_end(self) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                feed = await session.follow(TASK_CREATED, on_loss="end")
                draining = asyncio.create_task(drain(aiter(feed)))
                await asyncio.sleep(POLL_SECONDS)
                await mcp.stop()
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await draining

    @pytest.mark.asyncio
    async def test_ends_when_its_server_is_lost_before_the_first_subscription(
        self, capfire: CaptureLogfire
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                feed = await session.follow(TASK_CREATED, on_loss="end")
                await stop_under_open_feed(session, mcp)
                await mcp.start()
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await drain(aiter(feed))
        assert REOPENED not in {name for name, _, _ in connection_logs(capfire)}

    @pytest.mark.asyncio
    async def test_ends_when_its_client_is_replaced_while_the_position_is_pending(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        subscribed = record_subscribers(monkeypatch)
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                held = HeldPosition(mcp, monkeypatch)
                async with Session(held.connect, attempts=1) as session:
                    following = asyncio.create_task(
                        session.follow(TASK_CREATED, on_loss="end")
                    )
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        _ = await held.answered.wait()
                    await stop_under_open_feed(session, mcp)
                    await mcp.start()
                    replacement = await session.call(identity)
                    held.release.set()
                    feed = await following
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        await drain(aiter(feed))
        assert replacement is not held.clients[0]
        assert subscribed == [held.clients[0]]

    @pytest.mark.asyncio
    async def test_continues_from_a_given_cursor(self) -> None:
        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp) as session,
                worker(mcp) as other,
            ):
                start = (await session.follow(TASK_CREATED)).cursor
                missed = await created_task_id(other, "Missed.")
                feed = await session.follow(TASK_CREATED, cursor=start)
                occurrences = aiter(feed)
                received = await next_id(occurrences)
                await close(occurrences)
        assert received == missed

    @pytest.mark.parametrize("stream", [Ending, Failing])
    @pytest.mark.asyncio
    async def test_resumes_from_the_cursor_when_its_stream_drops_while_connected(
        self,
        monkeypatch: pytest.MonkeyPatch,
        capfire: CaptureLogfire,
        stream: type[Ending[StreamableHttpTransport]],
    ) -> None:
        dropped: list[Ending[StreamableHttpTransport]] = []

        def drop_first(
            client: HttpClient, event_type: str, *, cursor: str | None
        ) -> EventSubscription | Ending[StreamableHttpTransport]:
            if dropped:
                return subscribe(client, event_type, cursor=cursor)
            dropped.append(stream(client, event_type, cursor=cursor))
            return dropped[0]

        monkeypatch.setattr(connection, "subscribe", drop_first)
        pauses: list[float] = []

        async def pause(seconds: float) -> None:
            pauses.append(seconds)

        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp, sleep=pause) as session,
                worker(mcp) as other,
            ):
                feed = await session.follow(TASK_CREATED)
                occurrences = aiter(feed)
                waiting = asyncio.create_task(next_id(occurrences))
                await asyncio.sleep(POLL_SECONDS)
                after = await created_task_id(other, "After.")
                received = await waiting
                await close(occurrences)
        [resubscribed] = logs(capfire, "resubscribing to {event_type} from {cursor}")
        failures = logs(capfire, "event stream failed {event_type}")
        assert received == after
        assert pauses == [connection.RETRY_INTERVAL_SECONDS]
        assert resubscribed.attributes is not None
        assert resubscribed.attributes["cursor"] == dropped[0].cursor
        assert resubscribed.attributes["event_type"] == TASK_CREATED
        assert len(failures) == (1 if stream is Failing else 0)

    @pytest.mark.parametrize("on_loss", ["end", "retry"])
    @pytest.mark.parametrize("stream", [Ending, Failing])
    @pytest.mark.asyncio
    async def test_passes_a_dropped_stream_on_unless_the_loss_is_to_resume(
        self,
        monkeypatch: pytest.MonkeyPatch,
        stream: type[Ending[StreamableHttpTransport]],
        on_loss: Loss,
    ) -> None:
        monkeypatch.setattr(connection, "subscribe", stream)
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            feed = await session.follow(TASK_CREATED, on_loss=on_loss)
            if stream is Failing:
                with pytest.raises(RuntimeError, match="stream dropped"):
                    await drain(aiter(feed))
            else:
                await drain(aiter(feed))

    @pytest.mark.parametrize("on_loss", ["end", "resume", "retry"])
    @pytest.mark.asyncio
    async def test_raises_a_protocol_error_of_its_stream_on_a_connected_client(
        self, monkeypatch: pytest.MonkeyPatch, on_loss: Loss
    ) -> None:
        monkeypatch.setattr(connection, "subscribe", Rejecting)
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            feed = await session.follow(TASK_CREATED, on_loss=on_loss)
            with pytest.raises(
                connection.PROTOCOL_ERROR, match="events/stream rejected"
            ):
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await drain(aiter(feed))

    @pytest.mark.asyncio
    async def test_ends_when_its_stream_fails_with_a_lost_client(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:

        def failing_after_loss(
            client: HttpClient, event_type: str, *, cursor: str | None
        ) -> Failing[StreamableHttpTransport]:
            monkeypatch.setattr(client, "is_connected", disconnected)
            return Failing(client, event_type, cursor=cursor)

        monkeypatch.setattr(connection, "subscribe", failing_after_loss)
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            feed = await session.follow(TASK_CREATED, on_loss="end")
            await drain(aiter(feed))
        assert connection_logs(capfire) == [(LOST, WARN, None)]


class TestWaitActive:
    @pytest.mark.asyncio
    async def test_returns_once_the_server_has_activated_the_stream(self) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                feed = await session.follow(TASK_CREATED)
                occurrences = aiter(feed)
                waiting = asyncio.create_task(next_id(occurrences))
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await feed.wait_active()
                _ = waiting.cancel()
                with suppress(asyncio.CancelledError):
                    await waiting
                await close(occurrences)

    @pytest.mark.asyncio
    async def test_waits_for_the_replacement_of_a_stream_that_ended(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Nothing waits until the first stream, once active, has ended."""
        streams: asyncio.Queue[Gated[StreamableHttpTransport]] = asyncio.Queue()

        def gated(
            client: HttpClient, event_type: str, *, cursor: str | None
        ) -> Gated[StreamableHttpTransport]:
            stream = Gated(client, event_type, cursor=cursor)
            streams.put_nowait(stream)
            return stream

        monkeypatch.setattr(connection, "subscribe", gated)
        pausing = asyncio.Event()
        resume = asyncio.Event()

        async def pause(_seconds: float) -> None:
            pausing.set()
            _ = await resume.wait()

        async with (
            RestartableMcpServer() as mcp,
            session_on(mcp, sleep=pause) as session,
        ):
            feed = await session.follow(TASK_CREATED)
            draining = asyncio.create_task(drain(aiter(feed)))
            async with asyncio.timeout(EVENT_TIMEOUT):
                first = await streams.get()
                _ = await first.started.wait()
                first.gate.set()
                first.end.set()
                _ = await pausing.wait()
            waiting = asyncio.create_task(feed.wait_active())
            during_pause, _pending = await asyncio.wait([waiting], timeout=SETTLE)
            resume.set()
            async with asyncio.timeout(EVENT_TIMEOUT):
                replacement = await streams.get()
                _ = await replacement.started.wait()
            before_active, _pending = await asyncio.wait([waiting], timeout=SETTLE)
            replacement.gate.set()
            async with asyncio.timeout(EVENT_TIMEOUT):
                await waiting
            _ = draining.cancel()
            with suppress(asyncio.CancelledError):
                await draining
        assert not during_pause
        assert not before_active

    @pytest.mark.asyncio
    async def test_waits_while_the_stream_is_not_iterated(self) -> None:
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            feed = await session.follow(TASK_CREATED)
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(POLL_SECONDS):
                    await feed.wait_active()


class TestCursor:
    @pytest.mark.asyncio
    async def test_moves_with_the_delivered_occurrences(self) -> None:
        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp) as session,
                worker(mcp) as other,
            ):
                feed = await session.follow(TASK_CREATED)
                start = feed.cursor
                occurrences = aiter(feed)
                done = await created_task_id(other, "One.")
                received = await next_id(occurrences)
                await close(occurrences)
        assert received == done
        assert start is not None
        assert feed.cursor not in {None, start}

    @pytest.mark.asyncio
    async def test_is_at_the_last_occurrence_as_soon_as_the_feed_is_closed(
        self,
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with (
                RestartableMcpServer() as mcp,
                session_on(mcp) as session,
                worker(mcp) as other,
            ):
                feed = await session.follow(TASK_CREATED)
                start = feed.cursor
                occurrences = aiter(feed)
                _ = await created_task_id(other, "One.")
                _ = await next_id(occurrences)
                await close(occurrences)
                closed_at = feed.cursor
        assert start is not None
        assert closed_at not in {None, start}
