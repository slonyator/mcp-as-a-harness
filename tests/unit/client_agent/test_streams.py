import asyncio
from collections.abc import AsyncGenerator

import pytest
from logfire.testing import CaptureLogfire

from mcp_harness.client_agent.api import create_app
from mcp_harness.client_agent.streams import OpenStreams
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, connect, tolerate_unclosed_push_stream
from tests.unit.client_agent.asgi import serving
from tests.unit.client_agent.support import (
    assert_request_span_holds_its_subscription,
    create_and_complete,
    instrumented,
    request_spans,
)


class TestClose:
    @pytest.mark.asyncio
    async def test_closing_the_streams_ends_them_and_exports_the_request_span(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server()
        streams = OpenStreams()
        app = create_app(
            lambda: connect(server), server, "test", attempts=1, streams=streams
        )
        with tolerate_unclosed_push_stream(), instrumented(app):
            async with (
                serving(app) as served,
                connect(server) as worker,
                served.events() as stream,
            ):
                _ = await create_and_complete(worker, "Some text.")
                _ = await stream.next_event()
                streams.close()
                assert await stream.rest() == ""
                assert_request_span_holds_its_subscription(capfire)

    @pytest.mark.asyncio
    async def test_a_stream_opened_after_closing_ends_at_once(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server()
        streams = OpenStreams()
        app = create_app(
            lambda: connect(server), server, "test", attempts=1, streams=streams
        )
        with tolerate_unclosed_push_stream(), instrumented(app):
            async with serving(app) as served:
                streams.close()
                async with served.events() as stream:
                    assert await stream.rest() == ""
        assert len(request_spans(capfire)) == 1


class TestUntilClosed:
    @pytest.mark.asyncio
    async def test_yields_every_item_until_the_items_end(self) -> None:
        async def numbers() -> AsyncGenerator[int]:
            for number in (1, 2, 3):
                yield number

        received = [item async for item in OpenStreams().until_closed(numbers())]

        assert received == [1, 2, 3]

    @pytest.mark.asyncio
    async def test_ends_a_stream_that_is_waiting_when_the_streams_close(self) -> None:
        waiting = asyncio.Event()
        finished = asyncio.Event()

        async def silent() -> AsyncGenerator[int]:
            try:
                waiting.set()
                _ = await asyncio.Event().wait()
                yield 1
            finally:
                finished.set()

        streams = OpenStreams()
        stream = streams.until_closed(silent())
        pending = asyncio.create_task(anext(stream, None))
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await waiting.wait()
            streams.close()
            ended = await pending
            _ = await finished.wait()

        assert ended is None

    @pytest.mark.asyncio
    async def test_yields_nothing_once_the_streams_are_closed(self) -> None:
        closed_items: list[str] = []

        async def items() -> AsyncGenerator[str]:
            try:
                yield "late"
            finally:
                closed_items.append("closed")

        streams = OpenStreams()
        streams.close()

        received = [item async for item in streams.until_closed(items())]

        assert received == []
        assert closed_items == []
