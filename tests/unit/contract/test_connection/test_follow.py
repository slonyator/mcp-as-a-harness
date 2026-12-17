import asyncio

import pytest
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp_events import (
    EventSubscription,
)
from logfire.testing import CaptureLogfire

from mcp_harness.contract import (
    TASK_CREATED,
    Subscription,
    connection,
)
from mcp_harness.contract.connection import (
    ERROR_RESPONSE_MESSAGE,
    PROTOCOL_ERROR,
    UnavailableError,
)
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.spans import logs
from tests.support.client import (
    INFO,
    LOST,
    REOPENED,
    WARN,
    connection_logs,
    created_task_id,
    wait_for_logs,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.sessions import (
    POLL_SECONDS,
    HttpClient,
    Sleeps,
    close,
    disconnected,
    drain,
    identity,
    next_id,
    session_and_worker,
    session_on,
    worker,
)
from tests.support.streams import (
    OPEN_SUBSCRIPTION,
    Ending,
    ErrorResponding,
    Failing,
    Gapped,
    Gapping,
    Rejecting,
)

GAP = "event stream has a gap {event_type}"

pytestmark = [
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]


class TestFollow:
    @pytest.mark.asyncio
    async def test_delivers_only_events_after_the_call(self) -> None:
        async with session_and_worker() as (session, other):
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
    async def test_continues_after_the_last_occurrence_when_iterated_again(
        self,
    ) -> None:
        async with session_and_worker() as (session, other):
            feed = await session.follow(TASK_CREATED)
            first = aiter(feed)
            _ = await created_task_id(other, "One.")
            _ = await next_id(first)
            await close(first)
            second = await created_task_id(other, "Two.")
            again = aiter(feed)
            received = await next_id(again)
            await close(again)
        assert received == second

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
                return OPEN_SUBSCRIPTION(client, event_type, cursor=cursor)
            dropped.append(stream(client, event_type, cursor=cursor))
            return dropped[0]

        monkeypatch.setattr(Subscription, "open", drop_first)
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

    @pytest.mark.asyncio
    async def test_reports_a_gap_of_a_stream_that_ends_at_once(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        opened: list[Gapped[StreamableHttpTransport]] = []

        def gapped(
            client: HttpClient, event_type: str, *, cursor: str | None
        ) -> Gapped[StreamableHttpTransport]:
            opened.append(Gapped(client, event_type, cursor=cursor))
            return opened[-1]

        monkeypatch.setattr(Subscription, "open", gapped)
        monkeypatch.setattr(connection, "GAP_POLL_SECONDS", 0)
        paused = asyncio.Event()

        async def hold(_seconds: float) -> None:
            paused.set()
            _ = await asyncio.Event().wait()

        async with (
            RestartableMcpServer() as mcp,
            session_on(mcp, sleep=hold) as session,
        ):
            feed = await session.follow(TASK_CREATED)
            waiting = asyncio.create_task(next_id(aiter(feed)))
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await paused.wait()
            opened[0].truncated = True
            await asyncio.sleep(POLL_SECONDS)
            _ = waiting.cancel()
            with pytest.raises(asyncio.CancelledError):
                _ = await waiting
        [gap] = logs(capfire, GAP)
        assert gap.attributes is not None
        assert gap.attributes["event_type"] == TASK_CREATED
        assert gap.attributes["logfire.level_num"] == WARN

    @pytest.mark.asyncio
    async def test_reports_each_gap_once_without_an_event(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        opened: list[Gapping[StreamableHttpTransport]] = []

        def gapping(
            client: HttpClient, event_type: str, *, cursor: str | None
        ) -> Gapping[StreamableHttpTransport]:
            opened.append(Gapping(client, event_type, cursor=cursor))
            return opened[-1]

        monkeypatch.setattr(Subscription, "open", gapping)
        monkeypatch.setattr(connection, "GAP_POLL_SECONDS", 0)
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            feed = await session.follow(TASK_CREATED)
            waiting = asyncio.create_task(next_id(aiter(feed)))
            await wait_for_logs(capfire, GAP, 1)
            await asyncio.sleep(POLL_SECONDS)
            first = len(logs(capfire, GAP))
            opened[0].again.set()
            await wait_for_logs(capfire, GAP, 2)
            await asyncio.sleep(POLL_SECONDS)
            _ = waiting.cancel()
            with pytest.raises(asyncio.CancelledError):
                _ = await waiting
        gaps = logs(capfire, GAP)
        assert first == 1
        assert [(gap.attributes or {}).get("event_type") for gap in gaps] == [
            TASK_CREATED
        ] * 2
        assert [(gap.attributes or {}).get("logfire.level_num") for gap in gaps] == [
            WARN
        ] * 2

    @pytest.mark.asyncio
    async def test_raises_a_protocol_error_of_its_stream_on_a_connected_client(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(Subscription, "open", Rejecting)
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            feed = await session.follow(TASK_CREATED)
            with pytest.raises(
                connection.PROTOCOL_ERROR, match="events/stream rejected"
            ):
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await drain(aiter(feed))

    @pytest.mark.asyncio
    async def test_raises_an_error_response_on_its_stream(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        subscribed: list[HttpClient] = []

        def answered_with_an_error_response(
            client: HttpClient, event_type: str, *, cursor: str | None
        ) -> ErrorResponding[StreamableHttpTransport]:
            subscribed.append(client)
            return ErrorResponding(client, event_type, cursor=cursor)

        monkeypatch.setattr(Subscription, "open", answered_with_an_error_response)
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            first = await session.call(identity)
            feed = await session.follow(TASK_CREATED)
            with pytest.raises(PROTOCOL_ERROR, match=ERROR_RESPONSE_MESSAGE):
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await drain(aiter(feed))
            current = await session.call(identity)
        assert len(subscribed) == 1
        assert connection_logs(capfire) == []
        assert current is first

    @pytest.mark.asyncio
    async def test_resumes_when_its_stream_fails_with_a_lost_client(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        failed: list[Failing[StreamableHttpTransport]] = []

        def failing_once_after_loss(
            client: HttpClient, event_type: str, *, cursor: str | None
        ) -> EventSubscription | Failing[StreamableHttpTransport]:
            if failed:
                return OPEN_SUBSCRIPTION(client, event_type, cursor=cursor)
            monkeypatch.setattr(client, "is_connected", disconnected)
            failed.append(Failing(client, event_type, cursor=cursor))
            return failed[0]

        monkeypatch.setattr(Subscription, "open", failing_once_after_loss)
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp, session_on(mcp) as session:
                occurrences = aiter(await session.follow(TASK_CREATED))
                waiting = asyncio.create_task(next_id(occurrences))
                await wait_for_logs(capfire, REOPENED, 1)
                async with worker(mcp) as other:
                    after = await created_task_id(other, "After.")
                received = await waiting
                await close(occurrences)
        assert received == after
        assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]
