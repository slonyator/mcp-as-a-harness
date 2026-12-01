"""The `GET /events` request span reaches the exporter, with its descendants."""

import pytest
from logfire.testing import CaptureLogfire

from mcp_harness.client_agent.api import create_app
from mcp_harness.client_agent.streams import OpenStreams
from mcp_harness.mcp_server import create_server
from tests.client_agent.asgi import serving
from tests.client_agent.support import (
    assert_request_span_holds_its_subscription,
    create_and_complete,
    instrumented,
    request_spans,
)
from tests.conftest import connect, tolerate_unclosed_push_stream

pytestmark = pytest.mark.asyncio


async def test_disconnecting_exports_the_request_span(
    capfire: CaptureLogfire,
) -> None:
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream(), instrumented(app):
        async with serving(app) as served, connect(server) as worker:
            async with served.events() as stream:
                _ = await create_and_complete(worker, "Some text.")
                _ = await stream.next_event()
                assert request_spans(capfire) == []
            assert_request_span_holds_its_subscription(capfire)


async def test_closing_the_streams_ends_them_and_exports_the_request_span(
    capfire: CaptureLogfire,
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
            # Still connected: the server ended the request by itself.
            assert_request_span_holds_its_subscription(capfire)


async def test_a_stream_opened_after_closing_ends_at_once(
    capfire: CaptureLogfire,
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
