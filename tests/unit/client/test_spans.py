import pytest
from logfire.testing import CaptureLogfire
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import StatusCode

from mcp_harness.client.events import PROTOCOL_ERROR
from mcp_harness.client.spans import StreamLoss
from mcp_harness.contract import TASK_COMPLETED, subscribe
from mcp_harness.mcp_server import create_server
from tests.conftest import collect, connect, listen, tolerate_unclosed_push_stream
from tests.support.client import ERROR, WARN, create_and_complete

STREAM = "MCP send events/stream task.completed"
CONNECTION_CLOSED = "-32000"
INVALID_PARAMS = "-32602"
RENAMED = "SDK span of another name"


def finished(capfire: CaptureLogfire, name: str) -> ReadableSpan:
    [span] = [
        span
        for span in capfire.exporter.exported_spans
        if span.name == name
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
    ]
    return span


def end(name: str, code: str | None) -> None:
    method = "tools/call" if name.startswith("MCP send tools/call") else "events/stream"
    if name == RENAMED:
        method = "events/stream"
    with trace.get_tracer("test").start_as_current_span(
        name, attributes={"mcp.method.name": method}
    ) as span:
        if code is not None:
            span.set_attributes({"error.type": code, "rpc.response.status_code": code})
            span.set_status(StatusCode.ERROR, "failed")


def stream_spans(capfire: CaptureLogfire) -> list[ReadableSpan]:
    return [
        span
        for span in capfire.exporter.exported_spans
        if span.name.startswith("MCP send events/stream")
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
    ]


class TestOnStart:
    @pytest.mark.parametrize(
        ("name", "code", "level", "status"),
        [
            (STREAM, CONNECTION_CLOSED, WARN, StatusCode.UNSET),
            (STREAM, INVALID_PARAMS, ERROR, StatusCode.ERROR),
            (
                "MCP send tools/call get_task",
                CONNECTION_CLOSED,
                ERROR,
                StatusCode.ERROR,
            ),
            (STREAM, None, None, StatusCode.UNSET),
            (RENAMED, CONNECTION_CLOSED, WARN, StatusCode.UNSET),
        ],
        ids=["lost-server", "other-error", "other-method", "no-error", "renamed"],
    )
    def test_only_a_lost_events_stream_is_a_warning(
        self,
        capfire: CaptureLogfire,
        name: str,
        code: str | None,
        level: int | None,
        status: StatusCode,
    ) -> None:
        with StreamLoss():
            end(name, code)
        span = finished(capfire, name)
        assert (span.attributes or {}).get("logfire.level_num") == level
        assert span.status.status_code is status

    def test_a_stream_started_after_the_scope_keeps_its_error(
        self, capfire: CaptureLogfire
    ) -> None:
        with StreamLoss():
            pass
        end(STREAM, CONNECTION_CLOSED)
        assert finished(capfire, STREAM).status.status_code is StatusCode.ERROR

    @pytest.mark.asyncio
    @pytest.mark.asyncio
    async def test_a_stream_that_ends_normally_keeps_its_default_level(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server()
        with StreamLoss():
            async with connect(server) as worker, connect(server) as client:
                received = await listen(client, TASK_COMPLETED)
                _ = await create_and_complete(worker, "Finished.")
                _ = await received
        [span] = stream_spans(capfire)
        assert "logfire.level_num" not in (span.attributes or {})
        assert span.status.status_code is StatusCode.UNSET

    @pytest.mark.asyncio
    @pytest.mark.asyncio
    async def test_a_stream_the_server_refuses_stays_an_error(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server()
        with StreamLoss(), tolerate_unclosed_push_stream():
            async with connect(server) as client:
                with pytest.raises(PROTOCOL_ERROR):
                    _ = await collect(subscribe(client, "no.such.event"), 1)
        [span] = stream_spans(capfire)
        assert (span.attributes or {}).get("logfire.level_num") == ERROR
        assert span.status.status_code is StatusCode.ERROR
