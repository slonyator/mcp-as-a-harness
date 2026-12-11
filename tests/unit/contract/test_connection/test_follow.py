import asyncio

import pytest
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp_events import (
    EventSubscription,
)
from logfire.testing import CaptureLogfire

from mcp_harness.contract import (
    TASK_CREATED,
    connection,
    subscribe,
)
from mcp_harness.contract.connection import (
    ERROR_RESPONSE_MESSAGE,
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
    WARN,
    connection_logs,
    created_task_id,
    wait_for_logs,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.sessions import (
    POLL_SECONDS,
    HeldPosition,
    HttpClient,
    Sleeps,
    close,
    disconnected,
    drain,
    identity,
    next_id,
    record_subscribers,
    session_and_worker,
    session_on,
    stop_under_open_feed,
    worker,
)
from tests.support.streams import Ending, ErrorResponding, Failing, Rejecting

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
                await stop_under_open_feed(session, mcp)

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
        async with session_and_worker() as (session, other):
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

    @pytest.mark.parametrize("on_loss", ["resume", "end"])
    @pytest.mark.asyncio
    async def test_raises_an_error_response_on_its_stream(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire, on_loss: Loss
    ) -> None:
        subscribed: list[HttpClient] = []

        def answered_with_an_error_response(
            client: HttpClient, event_type: str, *, cursor: str | None
        ) -> ErrorResponding[StreamableHttpTransport]:
            subscribed.append(client)
            return ErrorResponding(client, event_type, cursor=cursor)

        monkeypatch.setattr(connection, "subscribe", answered_with_an_error_response)
        async with RestartableMcpServer() as mcp, session_on(mcp) as session:
            first = await session.call(identity)
            feed = await session.follow(TASK_CREATED, on_loss=on_loss)
            with pytest.raises(PROTOCOL_ERROR, match=ERROR_RESPONSE_MESSAGE):
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await drain(aiter(feed))
            current = await session.call(identity)
        assert len(subscribed) == 1
        assert connection_logs(capfire) == []
        assert current is first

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
