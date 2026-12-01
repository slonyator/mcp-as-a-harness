"""Only a stream that its server's loss ended is recorded as a warning."""

import pytest
from logfire.testing import CaptureLogfire
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import StatusCode

from mcp_harness.client_agent.mcp_errors import PROTOCOL_ERROR
from mcp_harness.client_agent.stream_loss import expected_stream_loss
from mcp_harness.contract import TASK_COMPLETED, subscribe
from mcp_harness.mcp_server import create_server
from tests.client_agent.support import ERROR, WARN, create_and_complete
from tests.conftest import collect, connect, listen, tolerate_unclosed_push_stream

_STREAM = "MCP send events/stream task.completed"
_CONNECTION_CLOSED = "-32000"
_INVALID_PARAMS = "-32602"


def _finished(capfire: CaptureLogfire, name: str) -> ReadableSpan:
    [span] = [
        span
        for span in capfire.exporter.exported_spans
        if span.name == name
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
    ]
    return span


def _end(name: str, code: str | None) -> None:
    with trace.get_tracer("test").start_as_current_span(name) as span:
        if code is not None:
            span.set_attributes({"error.type": code, "rpc.response.status_code": code})
            span.set_status(StatusCode.ERROR, "failed")


@pytest.mark.parametrize(
    ("name", "code", "level", "status"),
    [
        (_STREAM, _CONNECTION_CLOSED, WARN, StatusCode.UNSET),
        (_STREAM, _INVALID_PARAMS, ERROR, StatusCode.ERROR),
        ("MCP send tools/call get_task", _CONNECTION_CLOSED, ERROR, StatusCode.ERROR),
        (_STREAM, None, None, StatusCode.UNSET),
    ],
    ids=["lost-server", "other-error", "other-method", "no-error"],
)
def test_only_a_lost_events_stream_is_a_warning(
    capfire: CaptureLogfire,
    name: str,
    code: str | None,
    level: int | None,
    status: StatusCode,
) -> None:
    with expected_stream_loss():
        _end(name, code)
    span = _finished(capfire, name)
    assert (span.attributes or {}).get("logfire.level_num") == level
    assert span.status.status_code is status


def test_a_stream_started_after_the_scope_keeps_its_error(
    capfire: CaptureLogfire,
) -> None:
    with expected_stream_loss():
        pass
    _end(_STREAM, _CONNECTION_CLOSED)
    assert _finished(capfire, _STREAM).status.status_code is StatusCode.ERROR


def _stream_spans(capfire: CaptureLogfire) -> list[ReadableSpan]:
    return [
        span
        for span in capfire.exporter.exported_spans
        if span.name.startswith("MCP send events/stream")
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
    ]


@pytest.mark.asyncio
async def test_a_stream_that_ends_normally_keeps_its_default_level(
    capfire: CaptureLogfire,
) -> None:
    server = create_server()
    with expected_stream_loss():
        async with connect(server) as worker, connect(server) as client:
            received = await listen(client, TASK_COMPLETED)
            _ = await create_and_complete(worker, "Finished.")
            _ = await received
    [span] = _stream_spans(capfire)
    assert "logfire.level_num" not in (span.attributes or {})
    assert span.status.status_code is StatusCode.UNSET


@pytest.mark.asyncio
async def test_a_stream_the_server_refuses_stays_an_error(
    capfire: CaptureLogfire,
) -> None:
    server = create_server()
    with expected_stream_loss(), tolerate_unclosed_push_stream():
        async with connect(server) as client:
            with pytest.raises(PROTOCOL_ERROR):
                _ = await collect(subscribe(client, "no.such.event"), 1)
    [span] = _stream_spans(capfire)
    assert (span.attributes or {}).get("logfire.level_num") == ERROR
    assert span.status.status_code is StatusCode.ERROR
