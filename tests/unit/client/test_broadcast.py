import asyncio
from collections.abc import AsyncGenerator
from contextlib import aclosing

import pytest

from mcp_harness.client.broadcast import Streams
from mcp_harness.client.gateway import Snapshot
from tests.conftest import EVENT_TIMEOUT

SETTLE_STEPS = 20
DONE = Snapshot(task_id="t1", status="cancelled")


async def next_snapshot(stream: AsyncGenerator[Snapshot]) -> Snapshot | None:
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await anext(stream, None)


async def settle() -> None:
    for _ in range(SETTLE_STEPS):
        await asyncio.sleep(0)


class TestOpen:
    @pytest.mark.asyncio
    async def test_a_stream_gets_only_what_is_published_while_it_is_open(
        self,
    ) -> None:
        streams = Streams()
        streams.publish(DONE)
        late = streams.open()

        streams.close()

        assert await next_snapshot(late) is None


class TestPublish:
    @pytest.mark.asyncio
    async def test_every_open_stream_gets_each_outcome_in_order(self) -> None:
        streams = Streams()
        opened = [streams.open(), streams.open()]
        other = Snapshot(task_id="t2", status="cancelled")

        streams.publish(DONE)
        streams.publish(other)

        for stream in opened:
            assert [await next_snapshot(stream), await next_snapshot(stream)] == [
                DONE,
                other,
            ]

    @pytest.mark.asyncio
    async def test_reaches_no_stream_its_reader_has_closed(self) -> None:
        streams = Streams()
        stream = streams.open()
        streams.publish(DONE)
        async with aclosing(stream):
            _ = await next_snapshot(stream)

        streams.publish(DONE)

        assert await next_snapshot(stream) is None


class TestClose:
    @pytest.mark.asyncio
    async def test_ends_every_open_stream(self) -> None:
        streams = Streams()
        opened = [streams.open(), streams.open()]
        waiting = [asyncio.create_task(next_snapshot(stream)) for stream in opened]
        await settle()

        streams.close()

        assert [await task for task in waiting] == [None, None]

    @pytest.mark.asyncio
    async def test_a_stream_opened_after_closing_ends_at_once(self) -> None:
        streams = Streams()
        streams.close()

        received = await next_snapshot(streams.open())

        assert received is None
