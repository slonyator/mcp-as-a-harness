"""The `GET /events` request span reaches the exporter, with its descendants."""

from collections.abc import Generator
from contextlib import contextmanager
from typing import Final

import logfire
import pytest
from fastapi import FastAPI
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan

from mcp_harness.client_agent.api import create_app
from mcp_harness.client_agent.streams import OpenStreams
from mcp_harness.mcp_server import create_server
from tests.client_agent.asgi import serving
from tests.client_agent.support import create_and_complete
from tests.conftest import connect, tolerate_unclosed_push_stream
from tests.server_agent.helpers import logs

pytestmark = pytest.mark.asyncio

REQUEST: Final = "GET /events"
# FastAPI emits a native span of the same name when the app is not instrumented.
SCOPE: Final = "opentelemetry.instrumentation.fastapi"


@contextmanager
def instrumented(app: FastAPI) -> Generator[None]:
    """Trace the app's requests as `__main__` does."""
    with logfire.instrument_fastapi(app):
        yield


def request_spans(capfire: CaptureLogfire) -> list[ReadableSpan]:
    """The exported, finished `GET /events` request spans."""
    return [
        span
        for span in capfire.exporter.exported_spans
        if span.name == REQUEST
        and span.instrumentation_scope is not None
        and span.instrumentation_scope.name == SCOPE
        and span.attributes is not None
        and span.attributes.get("logfire.span_type") == "span"
    ]


def assert_request_span_holds_the_result_log(capfire: CaptureLogfire) -> None:
    """One finished request span is the parent of the `task result` log."""
    [request] = request_spans(capfire)
    [log] = logs(capfire, "task result {task_id}")
    context = request.get_span_context()
    assert context is not None
    assert log.parent is not None
    assert log.parent.trace_id == context.trace_id
    assert log.parent.span_id == context.span_id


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
            assert_request_span_holds_the_result_log(capfire)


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
            assert_request_span_holds_the_result_log(capfire)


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
