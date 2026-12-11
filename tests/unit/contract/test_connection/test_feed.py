import asyncio
from contextlib import (
    suppress,
)
from typing import Final

import pytest
from fastmcp.client.transports import StreamableHttpTransport

from mcp_harness.contract import (
    TASK_CREATED,
    connection,
)
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.support.client import (
    created_task_id,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.sessions import (
    POLL_SECONDS,
    HttpClient,
    close,
    drain,
    next_id,
    session_and_worker,
    session_on,
)
from tests.support.streams import Gated

SETTLE: Final = 0.1


pytestmark = [
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]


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
        async with session_and_worker() as (session, other):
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
        async with session_and_worker() as (session, other):
            feed = await session.follow(TASK_CREATED)
            start = feed.cursor
            occurrences = aiter(feed)
            _ = await created_task_id(other, "One.")
            _ = await next_id(occurrences)
            await close(occurrences)
            closed_at = feed.cursor
        assert start is not None
        assert closed_at not in {None, start}
