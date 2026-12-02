import pytest
from logfire.testing import CaptureLogfire

from mcp_harness.client_agent.api import create_app
from mcp_harness.client_agent.streams import OpenStreams
from mcp_harness.mcp_server import create_server
from tests.conftest import connect, tolerate_unclosed_push_stream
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
